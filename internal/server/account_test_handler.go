package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"doubao2api/internal/doubao"
)

type testAccountSink struct {
	text      strings.Builder
	hasReason bool
	brief     string
}

func (t *testAccountSink) OnText(delta string) { t.text.WriteString(delta) }
func (t *testAccountSink) OnReasoning(delta string) {
	if strings.TrimSpace(delta) != "" {
		t.hasReason = true
	}
}
func (t *testAccountSink) OnConversation(conv, section string) {}
func (t *testAccountSink) OnFinish(endType int, brief string)  { t.brief = brief }

// adminTestAccount 单账号定点连通性测试（不走号池轮换，严格使用指定账号的 Cookie / device_id / proxy）。
func (s *Server) adminTestAccount(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	var req struct {
		Name   string `json:"name"`
		Model  string `json:"model"`
		Prompt string `json:"prompt"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "请求体不是合法 JSON", "bad_json", "invalid_request_error")
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeErr(w, http.StatusBadRequest, "缺少账号名 name", "bad_request", "invalid_request_error")
		return
	}
	acct, ok := s.account(name)
	if !ok {
		writeErr(w, http.StatusNotFound, "账号不存在或未加载到网关: "+name, "account_not_found", "invalid_request_error")
		return
	}
	snap := s.modelsSnapshot()
	modelName := strings.TrimSpace(req.Model)
	if modelName == "" {
		modelName = firstNonEmpty(snap.DefaultModel(), "deepseek-v4-flash")
	}
	modelKey := snap.ResolveModel(modelName)
	effort := snap.ResolveEffort(modelName, modelKey, "", s.cfg.WorkMode.ReasoningEffort)

	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		prompt = "你好"
	}
	msgBytes, _ := json.Marshal(prompt)
	creq := &doubao.ChatRequest{
		Model:    modelName,
		Messages: []doubao.Msg{{Role: "user", Content: msgBytes}},
	}
	body, err := s.buildChatBody(creq, modelName, modelKey, effort, "", newUUID(), acct, nil, nil, "")
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "account": name, "model": modelName,
			"latency_ms": time.Since(started).Milliseconds(), "error": err.Error(),
		})
		return
	}
	target, err := s.buildURL(acct)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "account": name, "model": modelName,
			"latency_ms": time.Since(started).Milliseconds(), "error": err.Error(),
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "account": name, "model": modelName,
			"latency_ms": time.Since(started).Milliseconds(), "error": err.Error(),
		})
		return
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("Accept", "*/*")
	hreq.Header.Set("agw-js-conv", "str, str")
	hreq.Header.Set("last-event-id", "undefined")
	hreq.Header.Set("x-flow-trace", "04-0000000000000000000000000000000-0000000000000000-01")
	hreq.Header.Set("User-Agent", s.cfg.Upstream.UserAgent)
	hreq.Header.Set("Referer", "https://www.doubao.com/")
	hreq.Header.Set("Cookie", acct.Cookie)
	if csrf := extractCookieValue(acct.Cookie, "passport_csrf_token"); csrf != "" {
		hreq.Header.Set("X-Tt-Passport-Csrf-Token", csrf)
	}

	effProxy := maskProxy(s.effectiveProxy(acct))
	resp, err := s.streamClientFor(acct).Do(hreq)
	if err != nil {
		latMs := int(time.Since(started) / time.Millisecond)
		eMsg := "上游连接失败: " + err.Error()
		s.recordRequestLog(RequestLog{Model: modelName, Account: name, Status: http.StatusBadGateway, LatencyMs: latMs, Conv: "账号测试", Endpoint: "/admin/accounts/test", Error: eMsg})
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "account": name, "model": modelName, "aid": acct.LocalAppID, "proxy": effProxy,
			"latency_ms": latMs, "error": eMsg,
		})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "account": name, "model": modelName, "aid": acct.LocalAppID, "proxy": effProxy,
			"latency_ms": time.Since(started).Milliseconds(),
			"error":      "上游 HTTP " + http.StatusText(resp.StatusCode) + ": " + truncate(string(raw), 180),
		})
		return
	}

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(ct, "application/json") {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "account": name, "model": modelName, "aid": acct.LocalAppID, "proxy": effProxy,
			"latency_ms": time.Since(started).Milliseconds(),
			"error":      "上游返回业务错误: " + truncate(string(raw), 220),
		})
		return
	}

	sink := &testAccountSink{}
	if err := doubao.Pump(resp.Body, sink); err != nil && err != io.EOF {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "account": name, "model": modelName, "aid": acct.LocalAppID, "proxy": effProxy,
			"latency_ms": time.Since(started).Milliseconds(), "error": "流解析失败: " + err.Error(),
		})
		return
	}
	reply := strings.TrimSpace(sink.text.String())
	if reply == "" {
		reply = strings.TrimSpace(sink.brief)
	}
	if reply == "" {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "account": name, "model": modelName, "aid": acct.LocalAppID, "proxy": effProxy,
			"latency_ms": time.Since(started).Milliseconds(), "error": "上游没有返回内容（empty_response）",
		})
		return
	}
	quotaStatus := quotaNotExhausted
	var quotaCD time.Duration
	if !sink.hasReason && isQuotaExhaustedText(reply) {
		quotaStatus, quotaCD = s.confirmQuotaExhausted(ctx, acct, reply)
	}
	quotaOut := quotaStatus == quotaConfirmed || quotaStatus == quotaUnverified
	bad := quotaOut || strings.Contains(reply, "出了点问题") || strings.Contains(reply, "稍后重试") || strings.Contains(reply, "系统繁忙")
	errMsg := ""
	switch quotaStatus {
	case quotaConfirmed:
		s.pool.NoteQuotaExhausted(name, quotaCD, truncate(reply, 120))
		errMsg = "账号额度已用完（已按额度窗口恢复时间冷却）: " + truncate(reply, 120)
	case quotaUnverified:
		s.pool.NoteOverloadWithReason(name, truncate(reply, 120))
		errMsg = "疑似账号额度已用完（未通过额度接口核实，已短暂冷却）: " + truncate(reply, 120)
	default:
		if bad {
			errMsg = "上游返回错误话术: " + truncate(reply, 120)
		}
	}
	latMs := int(time.Since(started) / time.Millisecond)
	stCode := http.StatusOK
	if bad {
		stCode = http.StatusBadGateway
	}
	s.recordRequestLog(RequestLog{
		Model:     modelName,
		Account:   name,
		Status:    stCode,
		LatencyMs: latMs,
		Chars:     utf8.RuneCountInString(reply),
		Conv:      "账号测试",
		Endpoint:  "/admin/accounts/test",
		Error:     errMsg,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":         !bad,
		"account":    name,
		"model":      modelName,
		"aid":        acct.LocalAppID,
		"proxy":      effProxy,
		"prompt":     prompt,
		"reply":      truncate(reply, 600),
		"latency_ms": latMs,
		"error":      errMsg,
	})
}
