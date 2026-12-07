package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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

func TestQuotaGuardShortNormalAnswerAndTrustedVerification(t *testing.T) {
	newTestServer := func(t *testing.T, upstreamURL, poolStatePath string) *Server {
		t.Helper()
		tmp := filepath.Dir(poolStatePath)
		t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
		t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
		t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
		t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
		t.Setenv("DOUBAO2API_POOL_STATE", poolStatePath)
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
		// 保持默认 AgentBridge.Enabled == nil
		cfg.Upstream.ChatURL = upstreamURL + "/chat/completion"
		cfg.Upstream.TimeoutSeconds = 10
		cfg.Upstream.HeartbeatSeconds = 30
		cfg.Pool.Deterministic = true
		cfg.Pool.OverloadCooldown = "15s"
		return New(cfg)
	}

	t.Run("short_normal_answers_never_cool_or_failover", func(t *testing.T) {
		var quotaCalls int32
		var reqIdx int32
		replies := [][]string{
			{"翻译：免费额度已用完"},
			{"错误码 429 表示 quota exceeded"},
			{"免费额度已用完", "\n以上是示例译文"},
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/alice/commerce/sale/subscription/quota/summary/", func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&quotaCalls, 1)
			w.WriteHeader(http.StatusInternalServerError)
		})
		mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
			idx := int(atomic.AddInt32(&reqIdx, 1)) - 1
			chunks := replies[idx]
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			for _, ch := range chunks {
				b, _ := json.Marshal(map[string]string{"text": ch})
				_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
			}
			_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
		})
		upstream := httptest.NewServer(mux)
		defer upstream.Close()

		poolStatePath := filepath.Join(t.TempDir(), "pool_state.json")
		srv := newTestServer(t, upstream.URL, poolStatePath)

		for i, chunks := range replies {
			want := strings.Join(chunks, "")
			bodyJSON, _ := json.Marshal(map[string]any{
				"model":    "minimax-m4",
				"stream":   true,
				"messages": []map[string]any{{"role": "user", "content": "测试短回答 " + string(rune('A'+i))}},
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(bodyJSON))
			req.Header.Set("Authorization", "Bearer tok-test")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)

			if w.Code != http.StatusOK {
				t.Fatalf("case %d: expected 200, got %d: %s", i, w.Code, w.Body.String())
			}
			if got := w.Header().Get("X-Doubao-Account"); got != "acc-1" {
				t.Fatalf("case %d: expected acc-1 without failover, got %q", i, got)
			}
			if !strings.Contains(w.Body.String(), chunks[0]) {
				t.Fatalf("case %d: expected original short answer %q, got: %s", i, want, w.Body.String())
			}
		}
		if atomic.LoadInt32(&quotaCalls) != 0 {
			t.Fatalf("expected 0 quota API calls for non-banner short answers, got %d", quotaCalls)
		}
		for _, st := range srv.pool.Stats() {
			if st.Cooling {
				t.Fatalf("expected no account cooling for short normal answers, got %+v", st)
			}
		}
		if _, err := os.Stat(poolStatePath); err == nil {
			t.Fatalf("expected no persisted pool_state.json for short normal answers")
		}
	})

	t.Run("literal_banner_rejected_when_quota_api_reports_remaining", func(t *testing.T) {
		var quotaCalls int32
		banner := "近 7 天免费额度已用完，预计12月12日 20:30 恢复。开通订阅畅享更多额度。"
		mux := http.NewServeMux()
		mux.HandleFunc("/alice/commerce/sale/subscription/quota/summary/", func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&quotaCalls, 1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(testQuotaPayload("75", testQuotaWin{"window_limit_section", "monthly_quota", "100", "25", time.Now().Add(240 * time.Hour).UnixMilli()}))
		})
		mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			b, _ := json.Marshal(map[string]string{"text": banner})
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
			_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
		})
		upstream := httptest.NewServer(mux)
		defer upstream.Close()

		poolStatePath := filepath.Join(t.TempDir(), "pool_state.json")
		srv := newTestServer(t, upstream.URL, poolStatePath)

		// 1) 默认 Agent Bridge 流式 /v1/chat/completions
		req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"只输出原文"}]}`))
		req1.Header.Set("Authorization", "Bearer tok-test")
		w1 := httptest.NewRecorder()
		srv.ServeHTTP(w1, req1)
		if w1.Code != http.StatusOK || w1.Header().Get("X-Doubao-Account") != "acc-1" || !strings.Contains(w1.Body.String(), "免费额度已用完") {
			t.Fatalf("chat stream should replay literal answer on healthy account: code=%d acct=%q body=%s", w1.Code, w1.Header().Get("X-Doubao-Account"), w1.Body.String())
		}

		// 2) /v1/responses 流式路径
		req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"input":"只输出原文"}`))
		req2.Header.Set("Authorization", "Bearer tok-test")
		w2 := httptest.NewRecorder()
		srv.ServeHTTP(w2, req2)
		if w2.Code != http.StatusOK || w2.Header().Get("X-Doubao-Account") != "acc-1" || !strings.Contains(w2.Body.String(), "免费额度已用完") {
			t.Fatalf("responses stream should replay literal answer on healthy account: code=%d acct=%q body=%s", w2.Code, w2.Header().Get("X-Doubao-Account"), w2.Body.String())
		}

		if atomic.LoadInt32(&quotaCalls) != 2 {
			t.Fatalf("expected exactly 2 quota verification calls (no duplicate post-stream call), got %d", quotaCalls)
		}
		for _, st := range srv.pool.Stats() {
			if st.Cooling {
				t.Fatalf("healthy account must not be cooled when quota API reports remaining>0: %+v", st)
			}
		}
		if _, err := os.Stat(poolStatePath); err == nil {
			t.Fatalf("pool_state.json must not be written when quota API reports remaining>0")
		}
	})

	t.Run("unverified_banner_never_writes_persisted_long_cooldown", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("/alice/commerce/sale/subscription/quota/summary/", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		})
		mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			if strings.Contains(r.Header.Get("Cookie"), "acc1_cookie") {
				b, _ := json.Marshal(map[string]string{"text": "近 7 天免费额度已用完，预计12月12日 20:30 恢复。开通订阅畅享更多额度。"})
				_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
				_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
				return
			}
			b, _ := json.Marshal(map[string]string{"text": "切号后的正常回复"})
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
			_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
		})
		upstream := httptest.NewServer(mux)
		defer upstream.Close()

		poolStatePath := filepath.Join(t.TempDir(), "pool_state.json")
		srv := newTestServer(t, upstream.URL, poolStatePath)

		req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"input":"你好"}`))
		req.Header.Set("Authorization", "Bearer tok-test")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)

		if w.Code != http.StatusOK || w.Header().Get("X-Doubao-Account") != "acc-2" {
			t.Fatalf("expected failover to acc-2, got code=%d acct=%q body=%s", w.Code, w.Header().Get("X-Doubao-Account"), w.Body.String())
		}
		for _, st := range srv.pool.Stats() {
			if st.Name == "acc-1" {
				if !st.Cooling {
					t.Fatalf("expected short in-memory cooldown on acc-1, got %+v", st)
				}
				if st.CoolLeftMS > 60_000 {
					t.Fatalf("unverified text-only match must NOT set long cooldown, got %dms", st.CoolLeftMS)
				}
			}
		}
		if raw, err := os.ReadFile(poolStatePath); err == nil && strings.Contains(string(raw), "acc-1") {
			t.Fatalf("unverified text-only match must NOT persist cooldown to pool_state.json: %s", string(raw))
		}
	})

	t.Run("unrelated_feature_group_exhausted_keeps_chat_account", func(t *testing.T) {
		srv, w, poolStatePath := runQuotaBannerScenario(t, newTestServer, func() []byte {
			end := time.Now().Add(240 * time.Hour).UnixMilli()
			return testQuotaPayload("15,693",
				testQuotaWin{"window_limit_section", "monthly_quota", "16,200", "507", end},
				testQuotaWin{"window_limit_section", "image_generation_quota", "50", "50", end},
			)
		})
		if w.Code != http.StatusOK || w.Header().Get("X-Doubao-Account") != "acc-1" || !strings.Contains(w.Body.String(), "免费额度已用完") {
			t.Fatalf("unrelated feature group exhaustion must not remove chat account: code=%d acct=%q body=%s", w.Code, w.Header().Get("X-Doubao-Account"), w.Body.String())
		}
		assertNoCooling(t, srv)
		assertNotPersisted(t, poolStatePath)
	})

	t.Run("only_unrelated_group_exhausted_is_unattributable_short_cooldown", func(t *testing.T) {
		srv, w, poolStatePath := runQuotaBannerScenario(t, newTestServer, func() []byte {
			return testQuotaPayload("0", testQuotaWin{"window_limit_section", "image_generation_quota", "50", "50", time.Now().Add(48 * time.Hour).UnixMilli()})
		})
		if w.Code != http.StatusOK || w.Header().Get("X-Doubao-Account") != "acc-2" {
			t.Fatalf("expected short failover to acc-2, got code=%d acct=%q body=%s", w.Code, w.Header().Get("X-Doubao-Account"), w.Body.String())
		}
		assertShortCooling(t, srv, "acc-1")
		assertNotPersisted(t, poolStatePath)
	})

	t.Run("partial_chat_window_exhaustion_is_short_non_persisted", func(t *testing.T) {
		srv, w, poolStatePath := runQuotaBannerScenario(t, newTestServer, func() []byte {
			now := time.Now()
			return testQuotaPayload("6,295",
				testQuotaWin{"window_limit_section", "monthly_quota", "16,200", "16,200", now.Add(2 * time.Hour).UnixMilli()},
				testQuotaWin{"incentive_quota_section", "doubao_activity_reward_quota", "7,600", "1,305", now.Add(72 * time.Hour).UnixMilli()},
			)
		})
		if w.Code != http.StatusOK || w.Header().Get("X-Doubao-Account") != "acc-2" {
			t.Fatalf("expected short failover to acc-2, got code=%d acct=%q body=%s", w.Code, w.Header().Get("X-Doubao-Account"), w.Body.String())
		}
		assertShortCooling(t, srv, "acc-1")
		assertNotPersisted(t, poolStatePath)
	})

	t.Run("confirmed_uses_window_end_time_not_later_banner_date", func(t *testing.T) {
		// 正文声称 5 天后恢复，但可信接口显示对话窗口最早 2 小时后重置：冷却必须以 2 小时为准
		later := time.Now().Add(5 * 24 * time.Hour)
		banner := fmt.Sprintf("近 7 天免费额度已用完，预计%d月%d日 %02d:%02d 恢复。开通订阅畅享更多额度。", int(later.Month()), later.Day(), later.Hour(), later.Minute())
		srv, w, poolStatePath := runQuotaBannerScenarioWithText(t, newTestServer, banner, func() []byte {
			now := time.Now()
			return testQuotaPayload("0",
				testQuotaWin{"window_limit_section", "monthly_quota", "16,200", "16,200", now.Add(2 * time.Hour).UnixMilli()},
				testQuotaWin{"incentive_quota_section", "doubao_activity_reward_quota", "7,600", "7,600", now.Add(30 * time.Hour).UnixMilli()},
			)
		})
		if w.Code != http.StatusOK || w.Header().Get("X-Doubao-Account") != "acc-2" {
			t.Fatalf("expected failover to acc-2, got code=%d acct=%q body=%s", w.Code, w.Header().Get("X-Doubao-Account"), w.Body.String())
		}
		var left int64 = -1
		for _, st := range srv.pool.Stats() {
			if st.Name == "acc-1" && st.Cooling {
				left = st.CoolLeftMS
			}
		}
		if left < int64((115*time.Minute)/time.Millisecond) || left > int64((2*time.Hour)/time.Millisecond) {
			t.Fatalf("expected cooldown ≈ 2h from earliest chat window end_time (not banner date), got %dms", left)
		}
		raw, err := os.ReadFile(poolStatePath)
		if err != nil || !strings.Contains(string(raw), `"acc-1"`) {
			t.Fatalf("expected confirmed quota exhaustion to persist to pool_state.json, err=%v raw=%s", err, string(raw))
		}
	})
}

type testQuotaWin struct {
	section, group, total, used string
	endMs                       int64
}

// testQuotaPayload 按真实 quota/summary 结构（data.<section>.window_limit_groups[].window_limits[]）构造响应。
func testQuotaPayload(remaining string, wins ...testQuotaWin) []byte {
	data := map[string]any{"quota_remaining_amount": remaining}
	for _, w := range wins {
		sec, _ := data[w.section].(map[string]any)
		if sec == nil {
			sec = map[string]any{"usage_exhausted": false, "window_limit_groups": []any{}}
			data[w.section] = sec
		}
		sec["window_limit_groups"] = append(sec["window_limit_groups"].([]any), map[string]any{
			"feature_group": w.group,
			"window_limits": []any{map[string]any{
				"total_amount": w.total, "used_amount": w.used,
				"start_time": 0, "end_time": w.endMs, "window_type": 4,
			}},
		})
	}
	b, _ := json.Marshal(map[string]any{"code": 0, "data": data})
	return b
}

func runQuotaBannerScenario(t *testing.T, newSrv func(*testing.T, string, string) *Server, payload func() []byte) (*Server, *httptest.ResponseRecorder, string) {
	return runQuotaBannerScenarioWithText(t, newSrv, "近 7 天免费额度已用完，预计12月12日 20:30 恢复。开通订阅畅享更多额度。", payload)
}

func runQuotaBannerScenarioWithText(t *testing.T, newSrv func(*testing.T, string, string) *Server, banner string, payload func() []byte) (*Server, *httptest.ResponseRecorder, string) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/alice/commerce/sale/subscription/quota/summary/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload())
	})
	mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		text := "备用账号正常回复"
		if strings.Contains(r.Header.Get("Cookie"), "acc1_cookie") {
			text = banner
		}
		b, _ := json.Marshal(map[string]string{"text": text})
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	})
	upstream := httptest.NewServer(mux)
	t.Cleanup(upstream.Close)

	poolStatePath := filepath.Join(t.TempDir(), "pool_state.json")
	srv := newSrv(t, upstream.URL, poolStatePath)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"你好"}]}`))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	return srv, w, poolStatePath
}

func assertNoCooling(t *testing.T, srv *Server) {
	t.Helper()
	for _, st := range srv.pool.Stats() {
		if st.Cooling {
			t.Fatalf("expected no cooling, got %+v", st)
		}
	}
}

func assertShortCooling(t *testing.T, srv *Server, name string) {
	t.Helper()
	for _, st := range srv.pool.Stats() {
		if st.Name != name {
			continue
		}
		if !st.Cooling || st.CoolLeftMS > 60_000 {
			t.Fatalf("expected short (<=60s) in-memory cooldown on %s, got %+v", name, st)
		}
		return
	}
	t.Fatalf("account %s not found", name)
}

func assertNotPersisted(t *testing.T, poolStatePath string) {
	t.Helper()
	if raw, err := os.ReadFile(poolStatePath); err == nil && strings.Contains(string(raw), "acc-1") {
		t.Fatalf("cooldown must NOT be persisted to pool_state.json: %s", string(raw))
	}
}

func TestClassifyChatQuota(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.FixedZone("CST", 8*3600))
	ms := func(d time.Duration) int64 { return now.Add(d).UnixMilli() }
	monthly := func(total, used float64, end int64) quotaWindow {
		return quotaWindow{Section: "window_limit_section", FeatureGroup: "monthly_quota", Total: total, Used: used, EndMs: end}
	}
	reward := func(total, used float64, end int64) quotaWindow {
		return quotaWindow{Section: "incentive_quota_section", FeatureGroup: "doubao_activity_reward_quota", Total: total, Used: used, EndMs: end}
	}
	cases := []struct {
		name  string
		q     quotaResult
		want  chatQuotaState
		wantD time.Duration
	}{
		{"free_account_without_windows", quotaResult{hasRemainingAmount: true}, chatQuotaUnknown, 0},
		{"unrelated_group_only", quotaResult{windows: []quotaWindow{{Section: "window_limit_section", FeatureGroup: "image_generation_quota", Total: 5, Used: 5, EndMs: ms(time.Hour)}}}, chatQuotaUnknown, 0},
		{"unknown_section", quotaResult{windows: []quotaWindow{{Section: "enterprise_window_limit_section", FeatureGroup: "monthly_quota", Total: 5, Used: 5, EndMs: ms(time.Hour)}}}, chatQuotaUnknown, 0},
		{"available", quotaResult{windows: []quotaWindow{monthly(100, 10, ms(time.Hour))}}, chatQuotaAvailable, 0},
		{"partial", quotaResult{windows: []quotaWindow{monthly(100, 100, ms(time.Hour)), reward(10, 1, ms(2 * time.Hour))}}, chatQuotaAmbiguous, 0},
		{"remaining_amount_conflict", quotaResult{windows: []quotaWindow{monthly(100, 100, ms(time.Hour))}, hasRemainingAmount: true, remainingAmount: 50}, chatQuotaAmbiguous, 0},
		{"missing_end_time", quotaResult{windows: []quotaWindow{monthly(100, 100, 0)}}, chatQuotaAmbiguous, 0},
		{"expired_window_ignored", quotaResult{windows: []quotaWindow{monthly(100, 100, ms(-time.Minute)), reward(10, 1, ms(time.Hour))}}, chatQuotaAvailable, 0},
		{"future_window_ignored", quotaResult{windows: []quotaWindow{{Section: "window_limit_section", FeatureGroup: "monthly_quota", Total: 10, Used: 10, StartMs: ms(time.Hour), EndMs: ms(48 * time.Hour)}}}, chatQuotaUnknown, 0},
		{"exhausted_earliest_end", quotaResult{windows: []quotaWindow{monthly(100, 100, ms(3 * time.Hour)), reward(10, 10, ms(90 * time.Minute))}, hasRemainingAmount: true}, chatQuotaExhausted, 90 * time.Minute},
		{"exhausted_capped_7d", quotaResult{windows: []quotaWindow{monthly(100, 120, ms(30 * 24 * time.Hour))}}, chatQuotaExhausted, maxQuotaCooldown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, d := classifyChatQuota(tc.q, now)
			if got != tc.want || d != tc.wantD {
				t.Fatalf("got (%v, %v), want (%v, %v)", got, d, tc.want, tc.wantD)
			}
		})
	}
}

func TestExtractQuotaWindowsRealShape(t *testing.T) {
	raw := `{"code":0,"data":{"quota_remaining_amount":"21,988",
		"incentive_quota_section":{"usage_exhausted":false,"window_limit_groups":[{"feature_group":"doubao_activity_reward_quota","feature_group_name":"活动赠送额度","window_limits":[{"end_time":1796875513693,"start_time":0,"total_amount":"7,600","used_amount":"1,305","window_type":3}]}]},
		"window_limit_section":{"usage_exhausted":false,"window_limit_groups":[{"feature_group":"monthly_quota","feature_group_name":"","window_limits":[{"end_time":1798702117599,"start_time":0,"total_amount":"16,200","used_amount":"507","window_type":4}]}]},
		"enterprise_window_limit_section":{"usage_exhausted":false,"window_limit_groups":[]}}}`
	var payload map[string]any
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatal(err)
	}
	wins := extractQuotaWindows(payload["data"].(map[string]any))
	if len(wins) != 2 {
		t.Fatalf("expected 2 windows, got %+v", wins)
	}
	var sumRemain float64
	for _, w := range wins {
		if !chatQuotaSections[w.Section] || !chatQuotaFeatureGroups[w.FeatureGroup] || w.EndMs <= 0 {
			t.Fatalf("unexpected window attribution: %+v", w)
		}
		sumRemain += w.Total - w.Used
	}
	if sumRemain != 21988 {
		t.Fatalf("chat windows remaining should equal quota_remaining_amount 21988, got %v", sumRemain)
	}
}
