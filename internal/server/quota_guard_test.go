package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"doubao2api/internal/config"
)

func TestParseQuotaCooldown(t *testing.T) {
	loc := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 5, 22, 45, 0, 0, loc)
	cd := parseQuotaCooldown("近 7 天免费额度已用完，预计12月12日 20:30 恢复。开通订阅畅享更多额度。", now)
	want := time.Date(2026, 12, 12, 20, 30, 0, 0, loc).Sub(now)
	if cd != want {
		t.Fatalf("got %v, want %v", cd, want)
	}
	// Fallback when no date
	cd2 := parseQuotaCooldown("免费额度已用完", now)
	if cd2 != 6*time.Hour {
		t.Fatalf("expected 6h fallback, got %v", cd2)
	}
}

func TestQuotaExhaustedAutoCooldownAndFailover(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie := r.Header.Get("Cookie")
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if strings.Contains(cookie, "acc_empty") {
			msg := "近 7 天免费额度已用完，预计12月12日 20:30 恢复。开通订阅畅享更多额度。"
			b, _ := json.Marshal(map[string]string{"text": msg})
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
			_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
			return
		}
		b, _ := json.Marshal(map[string]string{"text": "来自备用账号的正常回复"})
		_, _ = w.Write([]byte("event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"c-ok\",\"section_id\":\"s1\"}}\n\n"))
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer upstream.Close()

	tmp := t.TempDir()
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	t.Setenv("DOUBAO2API_ADMIN_TOKEN", "tok-test")

	f := false
	cfg := &config.Config{
		APIKeys:      []string{"tok-test"},
		DefaultModel: "minimax-m4",
		Models:       []string{"minimax-m4"},
		Accounts: []config.Account{
			{Name: "acc-1", Cookie: "sessionid=acc_empty", DeviceID: "111", LocalAppID: "582478", Priority: 1},
			{Name: "acc-2", Cookie: "sessionid=acc_good", DeviceID: "222", LocalAppID: "582478", Priority: 10},
		},
	}
	cfg.WorkMode.Enabled = true
	cfg.AgentBridge.Enabled = &f
	cfg.Upstream.ChatURL = upstream.URL
	cfg.Upstream.TimeoutSeconds = 10
	cfg.Upstream.HeartbeatSeconds = 30
	cfg.Upstream.FlattenHistory = true
	srv := New(cfg)

	// Streaming Responses API request: should hit acc-1 (priority 1), detect quota exhausted, cool acc-1, and seamlessly failover to acc-2!
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"input":"你好"}`))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 after failover, got %d: %s", w.Code, w.Body.String())
	}
	body := w.Body.String()
	if !strings.Contains(body, "来自备用账号的正常回复") {
		t.Fatalf("expected backup account reply, got: %s", body)
	}
	if strings.Contains(body, "免费额度已用完") {
		t.Fatalf("quota exhausted notice leaked into client stream: %s", body)
	}

	// Verify acc-1 is now marked cooling in pool stats
	foundCooling := false
	for _, st := range srv.pool.Stats() {
		if st.Name == "acc-1" && st.Cooling && strings.Contains(st.Reason, "免费额度已用完") {
			foundCooling = true
		}
	}
	if !foundCooling {
		t.Fatalf("expected acc-1 to be cooling with quota reason, stats=%+v", srv.pool.Stats())
	}
}

func TestTransient502CompactRetryAndFailoverLogs(t *testing.T) {
	var mu sync.Mutex
	acc2BodyLens := []int{}
	acc2Calls := 0

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		cookie := r.Header.Get("Cookie")
		if strings.Contains(cookie, "acc1_cookie") {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			b, _ := json.Marshal(map[string]string{"text": "近 7 天免费额度已用完，预计12月12日 20:05 恢复。"})
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
			_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
			return
		}
		mu.Lock()
		acc2Calls++
		callNo := acc2Calls
		acc2BodyLens = append(acc2BodyLens, len(raw))
		mu.Unlock()
		if callNo == 1 {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html><title>502 Bad Gateway</title><center>openresty</center></html>"))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		b, _ := json.Marshal(map[string]string{"text": "重试降级后成功回复"})
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer upstream.Close()

	tmp := t.TempDir()
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	t.Setenv("DOUBAO2API_ADMIN_TOKEN", "tok-test")

	f := false
	cfg := &config.Config{
		APIKeys:      []string{"tok-test"},
		DefaultModel: "minimax-m4",
		Models:       []string{"minimax-m4"},
		Accounts: []config.Account{
			{Name: "acc-1", Cookie: "sessionid=acc1_cookie", DeviceID: "111", Priority: 1},
			{Name: "acc-2", Cookie: "sessionid=acc2_cookie", DeviceID: "222", Priority: 10},
		},
	}
	cfg.WorkMode.Enabled = true
	cfg.AgentBridge.Enabled = &f
	cfg.Upstream.ChatURL = upstream.URL
	cfg.Upstream.TimeoutSeconds = 10
	cfg.Upstream.HeartbeatSeconds = 30
	cfg.Upstream.FlattenHistory = true
	cfg.Pool.Deterministic = true
	cfg.Pool.OverloadCooldown = "15s"

	srv := New(cfg)
	srv.transientRetryDelay = 10 * time.Millisecond

	// 构造含超长多轮历史（超过 15,000 字符）的 /v1/responses 请求
	var inputMsgs []map[string]any
	for i := 0; i < 8; i++ {
		inputMsgs = append(inputMsgs,
			map[string]any{"role": "user", "content": "历史问题 " + strings.Repeat("甲乙丙丁", 200)},
			map[string]any{"role": "assistant", "content": "历史超长回复 " + strings.Repeat("<div>code</div>", 260)},
		)
	}
	inputMsgs = append(inputMsgs, map[string]any{"role": "user", "content": "请继续总结"})
	reqBytes, _ := json.Marshal(map[string]any{
		"model":  "minimax-m4",
		"stream": true,
		"input":  inputMsgs,
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqBytes))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 after quota failover + 502 compact retry, got %d: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "重试降级后成功回复") {
		t.Fatalf("expected retry reply, got: %s", w.Body.String())
	}

	mu.Lock()
	defer mu.Unlock()
	if acc2Calls != 2 || len(acc2BodyLens) != 2 {
		t.Fatalf("expected acc-2 to be called twice (initial + compact retry), got %d", acc2Calls)
	}
	if acc2BodyLens[1] >= acc2BodyLens[0] {
		t.Fatalf("expected compact retry body (%d bytes) to be smaller than initial body (%d bytes)", acc2BodyLens[1], acc2BodyLens[0])
	}

	// 验证请求日志里记录了完整的切号与重试原因链
	reqLogReq := httptest.NewRequest(http.MethodGet, "/admin/logs?limit=5", nil)
	reqLogReq.RemoteAddr = "127.0.0.1:12345"
	reqLogReq.Header.Set("Authorization", "Bearer tok-test")
	wLog := httptest.NewRecorder()
	srv.ServeHTTP(wLog, reqLogReq)
	logResp := wLog.Body.String()
	wantChain := "acc-1(额度用完) → acc-2(502) → acc-2(重试)"
	if !strings.Contains(logResp, wantChain) {
		t.Fatalf("expected request log account chain %q, got: %s", wantChain, logResp)
	}
}

func TestPeekStreamForQuotaLargeFullMsgNotify(t *testing.T) {
	hugeEcho := strings.Repeat("用户长上下文内容ABC123", 6000) // > 120KB FULL_MSG_NOTIFY
	ackEv := "event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-big-1\",\"section_id\":\"sec-1\"}}\n\n"
	fullMsgEv := "event: FULL_MSG_NOTIFY\ndata: {\"message\":{\"content\":\"" + hugeEcho + "\"}}\n\n"
	quotaChunkEv := "event: STREAM_CHUNK\ndata: {\"patch_op\":[{\"patch_value\":{\"content_block\":[{\"block_type\":10000,\"content\":{\"text_block\":{\"text\":\"近 7 天免费额度已用完，预计12月12日 20:30 恢复。开通订阅畅享更多额度。\"}}}]}}]}\n\n"

	// 1. 长上下文 + 额度耗尽：必须穿透 >120KB FULL_MSG_NOTIFY 成功拦截
	_, qmsg := peekStreamForQuota(strings.NewReader("event: SSE_HEARTBEAT\ndata: {}\n\n" + ackEv + fullMsgEv + quotaChunkEv))
	if !strings.Contains(qmsg, "免费额度已用完") || !strings.Contains(qmsg, "12月12日 20:30") {
		t.Fatalf("expected quota exhausted to be caught after >120KB FULL_MSG_NOTIFY, got %q", qmsg)
	}

	// 2. 长上下文 + 正常思考/正文：不能误判，且 SSE_ACK 与正文需完整重放
	normalEv := "event: STREAM_CHUNK\ndata: {\"patch_op\":[{\"patch_value\":{\"content_block\":[{\"block_type\":10040,\"content\":{\"thinking_block\":{\"streaming_title\":\"正在分析\"}}}]}}]}\n\n" +
		"event: CHUNK_DELTA\ndata: {\"text\":\"正常回答内容\"}\n\n" +
		"event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"
	rdr, qmsg2 := peekStreamForQuota(strings.NewReader(ackEv + fullMsgEv + normalEv))
	if qmsg2 != "" {
		t.Fatalf("unexpected quota hit on normal stream: %q", qmsg2)
	}
	replayed, err := io.ReadAll(rdr)
	if err != nil {
		t.Fatalf("read replayed stream: %v", err)
	}
	s := string(replayed)
	if !strings.Contains(s, "conv-big-1") || !strings.Contains(s, "正在分析") || !strings.Contains(s, "正常回答内容") {
		t.Fatalf("replayed stream missing expected frames: %s", s)
	}
	if strings.Contains(s, "FULL_MSG_NOTIFY") {
		t.Fatalf("expected FULL_MSG_NOTIFY to be dropped from peek buffer")
	}
}

func TestQuotaExhaustedFailoverDefaultAgentBridgeOpenAIStream(t *testing.T) {
	// 使用默认配置（AgentBridge.Enabled == nil，无客户端 tools，进入 forwardAgentWithTools）：
	// 验证默认 OpenAI 流式路径同样执行 peekStreamForQuota，命中额度用完自动冷却并无感切换到 acc-2。
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if strings.Contains(r.Header.Get("Cookie"), "acc1_cookie") {
			b, _ := json.Marshal(map[string]string{"text": "近 7 天免费额度已用完，预计12月12日 20:30 恢复。开通订阅畅享更多额度。"})
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
			_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
			return
		}
		b, _ := json.Marshal(map[string]string{"text": "默认流式路径切号成功"})
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer upstream.Close()

	tmp := t.TempDir()
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	t.Setenv("DOUBAO2API_POOL_STATE", filepath.Join(tmp, "pool_state.json"))

	cfg := &config.Config{
		APIKeys:      []string{"tok-test"},
		DefaultModel: "minimax-m4",
		Models:       []string{"minimax-m4"},
		Accounts: []config.Account{
			{Name: "acc-1", Cookie: "sessionid=acc1_cookie", DeviceID: "", Priority: 1},
			{Name: "acc-2", Cookie: "sessionid=acc2_cookie", DeviceID: "", Priority: 10},
		},
	}
	cfg.WorkMode.Enabled = true
	// 保持 cfg.AgentBridge.Enabled == nil（默认开启）
	cfg.Upstream.ChatURL = upstream.URL
	cfg.Upstream.TimeoutSeconds = 10
	cfg.Upstream.HeartbeatSeconds = 30
	cfg.Pool.Deterministic = true
	srv := New(cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"你好"}]}`))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 after failover, got %d: %s", w.Code, w.Body.String())
	}
	body := w.Body.String()
	if !strings.Contains(body, "默认流式路径切号成功") {
		t.Fatalf("expected backup account reply, got: %s", body)
	}
	if strings.Contains(body, "免费额度已用完") {
		t.Fatalf("quota exhausted notice leaked into default agent stream: %s", body)
	}
	if got := w.Header().Get("X-Doubao-Account"); got != "acc-2" {
		t.Fatalf("expected X-Doubao-Account=acc-2, got %q", got)
	}
}
