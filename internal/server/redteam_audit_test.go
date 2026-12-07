package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"doubao2api/internal/config"
	"doubao2api/internal/doubao"
	"doubao2api/internal/pool"
)

func TestResponsesEmptyResponseDoesNotDoubleWriteJSON(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1,\"msg_finish_attr\":{\"brief\":\"\"}}\n\n"))
	}))
	defer up.Close()

	srv := newTestServer(t, up.URL)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"doubao","stream":false,"input":"你好"}`))
	req.Header.Set("Authorization", "Bearer sk-down")
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if w.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d body=%s", w.Code, w.Body.String())
	}
	var obj map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &obj); err != nil {
		t.Fatalf("response body must be a single valid JSON object (no double-write), err=%v body=%q", err, w.Body.String())
	}
}

func TestOpenAIStreamPrematureEOFAndMaxTokens(t *testing.T) {
	// 1. 提前 EOF（无 SSE_REPLY_END）必须输出 error 帧且不发 [DONE]
	upEOF := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"半截回答\"}\n\n"))
	}))
	defer upEOF.Close()
	srvEOF := newTestServer(t, upEOF.URL)
	f := false
	srvEOF.cfg.AgentBridge.Enabled = &f

	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"doubao","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req1.Header.Set("Authorization", "Bearer sk-down")
	w1 := httptest.NewRecorder()
	srvEOF.ServeHTTP(w1, req1)
	if !strings.Contains(w1.Body.String(), `"upstream_stream_error"`) || strings.Contains(w1.Body.String(), "data: [DONE]") {
		t.Fatalf("expected SSE error without [DONE] on premature EOF, got:\n%s", w1.Body.String())
	}

	// 2. max_tokens / max_completion_tokens 截断 + 负数返回 400
	longText := strings.Repeat("这是一段用于验证最大输出限制的长正文内容。", 20)
	upLong := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		b, _ := json.Marshal(map[string]string{"text": longText})
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer upLong.Close()
	srvLong := newTestServer(t, upLong.URL)
	srvLong.cfg.AgentBridge.Enabled = &f

	// 负数拒绝
	reqNeg := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"doubao","max_tokens":-1,"messages":[{"role":"user","content":"hi"}]}`))
	reqNeg.Header.Set("Authorization", "Bearer sk-down")
	wNeg := httptest.NewRecorder()
	srvLong.ServeHTTP(wNeg, reqNeg)
	if wNeg.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for negative max_tokens, got %d", wNeg.Code)
	}

	// 非流式 max_completion_tokens=10
	reqWhole := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"doubao","stream":false,"max_completion_tokens":10,"messages":[{"role":"user","content":"hi"}]}`))
	reqWhole.Header.Set("Authorization", "Bearer sk-down")
	wWhole := httptest.NewRecorder()
	srvLong.ServeHTTP(wWhole, reqWhole)
	if wWhole.Code != http.StatusOK {
		t.Fatalf("whole status=%d body=%s", wWhole.Code, wWhole.Body.String())
	}
	var resWhole struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(wWhole.Body.Bytes(), &resWhole); err != nil {
		t.Fatalf("unmarshal whole: %v", err)
	}
	if len(resWhole.Choices) != 1 || resWhole.Choices[0].FinishReason != "length" {
		t.Fatalf("expected finish_reason=length, got %+v", resWhole)
	}
	if resWhole.Usage.CompletionTokens <= 0 || resWhole.Usage.CompletionTokens > 10 {
		t.Fatalf("expected 0 < completion_tokens <= 10, got %d", resWhole.Usage.CompletionTokens)
	}

	// 流式 max_tokens=10
	reqStream := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"doubao","stream":true,"max_tokens":10,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hi"}]}`))
	reqStream.Header.Set("Authorization", "Bearer sk-down")
	wStream := httptest.NewRecorder()
	srvLong.ServeHTTP(wStream, reqStream)
	if !strings.Contains(wStream.Body.String(), `"finish_reason":"length"`) {
		t.Fatalf("expected finish_reason=length in stream, got:\n%s", wStream.Body.String())
	}
}

func TestAnthropicEmptyToolResultPreservesTurn(t *testing.T) {
	var captured string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		captured = string(raw)
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"已完成\"}\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer up.Close()

	srv := newTestServer(t, up.URL)
	payload := `{"model":"doubao","max_tokens":128,"stream":false,"messages":[` +
		`{"role":"user","content":"mkdir foo"},` +
		`{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"mkdir foo"}}]},` +
		`{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":""}]}` +
		`]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(payload))
	req.Header.Set("x-api-key", "sk-down")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(captured, "[工具返回 id=toolu_1]") || !strings.Contains(captured, "(empty)") {
		t.Fatalf("empty tool_result was dropped! upstream body=%s", truncate(captured, 500))
	}
}

func TestResponsesIncludesReasoningItemInOutput(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = w.Write([]byte("event: STREAM_CHUNK\ndata: {\"patch_op\":[{\"patch_value\":{\"content_block\":[{\"block_type\":10040,\"content\":{\"thinking_block\":{\"streaming_title\":\"这是一段很长的深度思考摘要内容用来验证输出项\"}}}]}}]}\n\n"))
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"最终答案\"}\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer up.Close()

	srv := newTestServer(t, up.URL)
	// 非流式在 reasoning 阶段触顶 -> output 仍应包含 reasoning 项（status=incomplete），而不是空数组 []
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"doubao","stream":false,"max_output_tokens":5,"input":"hi"}`))
	req.Header.Set("Authorization", "Bearer sk-down")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	var resp struct {
		Status string           `json:"status"`
		Output []map[string]any `json:"output"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.Status != "incomplete" || len(resp.Output) != 1 || resp.Output[0]["type"] != "reasoning" || resp.Output[0]["status"] != "incomplete" {
		t.Fatalf("expected incomplete reasoning item in output, got %+v", resp)
	}
}

func TestAdminAuthBlocksProxyHeadersAndRequiresTokenOnLoopback(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer up.Close()

	// 1. 未设 admin_token 时：无转发头的直连回环允许，但带 X-Forwarded-For 的回环必须拒绝
	srvNoTok := newTestServer(t, up.URL)
	r1 := httptest.NewRequest(http.MethodGet, "/admin/keys", nil)
	r1.RemoteAddr = "127.0.0.1:12345"
	w1 := httptest.NewRecorder()
	srvNoTok.ServeHTTP(w1, r1)
	if w1.Code != http.StatusOK {
		t.Fatalf("direct loopback without admin_token should pass, got %d", w1.Code)
	}
	r2 := httptest.NewRequest(http.MethodGet, "/admin/keys", nil)
	r2.RemoteAddr = "127.0.0.1:12345"
	r2.Header.Set("X-Forwarded-For", "203.0.113.10")
	w2 := httptest.NewRecorder()
	srvNoTok.ServeHTTP(w2, r2)
	if w2.Code != http.StatusForbidden {
		t.Fatalf("loopback with X-Forwarded-For must be forbidden, got %d", w2.Code)
	}

	// 2. 配置了 admin_token 时：即使直连回环也必须校验 token
	srvNoTok.cfg.AdminToken = "secret-admin-tok"
	r3 := httptest.NewRequest(http.MethodGet, "/admin/keys", nil)
	r3.RemoteAddr = "127.0.0.1:12345"
	w3 := httptest.NewRecorder()
	srvNoTok.ServeHTTP(w3, r3)
	if w3.Code != http.StatusForbidden {
		t.Fatalf("loopback without Bearer token must be forbidden when admin_token is set, got %d", w3.Code)
	}
	r4 := httptest.NewRequest(http.MethodGet, "/admin/keys", nil)
	r4.RemoteAddr = "127.0.0.1:12345"
	r4.Header.Set("Authorization", "Bearer secret-admin-tok")
	w4 := httptest.NewRecorder()
	srvNoTok.ServeHTTP(w4, r4)
	if w4.Code != http.StatusOK {
		t.Fatalf("loopback with valid admin_token should pass, got %d", w4.Code)
	}
}

func TestDisabledModelBlockedViaAliasAndRawKey(t *testing.T) {
	disabled := false
	cfg := &config.Config{
		DefaultModel: "doubao",
		Models:       []string{"doubao", "deepseek-v4-pro"},
		ModelAliases: map[string]string{
			"doubao":                         "5",
			"deepseek-v4-pro":                "person-deepseek-v4-pro-ga-260813",
			"deepseek":                       "person-deepseek-v4-pro-ga-260813",
			"person-deepseek-v4-pro-ga-260813": "person-deepseek-v4-pro-ga-260813",
		},
		ModelParams: map[string]config.ModelParam{
			"deepseek-v4-pro": {Enabled: &disabled},
		},
	}
	snap := newModelSnapshot(cfg, "doubao")
	if !snap.ModelEnabled("doubao") {
		t.Fatal("doubao should remain enabled")
	}
	for _, alias := range []string{"deepseek-v4-pro", "deepseek", "person-deepseek-v4-pro-ga-260813"} {
		if snap.ModelEnabled(alias) {
			t.Fatalf("disabled model must be blocked via alias/raw key %q", alias)
		}
	}
}

func TestProxyMaskValidationAndFailClosed(t *testing.T) {
	// 含非法未转义密码的代理串不得泄漏明文密码
	rawBad := "socks5://alice:superSecret%ZZ@1.2.3.4:1080"
	masked := maskProxy(rawBad)
	if strings.Contains(masked, "superSecret") {
		t.Fatalf("maskProxy leaked secret: %q", masked)
	}
	if _, err := parseProxyURL(rawBad); err == nil || strings.Contains(err.Error(), "superSecret") {
		t.Fatalf("parseProxyURL should fail without leaking secret, err=%v", err)
	}
	if _, err := parseProxyURL("socks5://1.2.3.4"); err == nil {
		t.Fatal("parseProxyURL must reject proxy URL missing port")
	}
	// 非法代理必须 fail-closed，不能回退到直连 client
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer up.Close()
	srv := newTestServer(t, up.URL)
	cli := srv.clientForProxy("socks5://1.2.3.4", false)
	if cli == srv.http {
		t.Fatal("invalid proxy must fail-closed, not fall back to direct s.http")
	}
	if _, err := cli.Get(up.URL); err == nil {
		t.Fatal("expected error from fail-closed proxy client")
	}
}

func TestEmptyKeysJSONDoesNotResurrectConfigKeys(t *testing.T) {
	tmp := t.TempDir()
	keysFile := filepath.Join(tmp, "keys.json")
	if err := os.WriteFile(keysFile, []byte("[]\n"), 0o600); err != nil {
		t.Fatalf("write empty keys.json: %v", err)
	}
	t.Setenv("DOUBAO2API_KEYS", keysFile)
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_POOL_STATE", filepath.Join(tmp, "pool_state.json"))

	cfgMap := map[string]any{
		"listen":        "127.0.0.1:0",
		"api_keys":      []string{"sk-should-not-resurrect"},
		"accounts":      []map[string]any{{"name": "a1", "cookie": "sessionid=a1"}},
		"default_model": "doubao",
		"upstream":      map[string]any{"chat_url": "https://www.doubao.com/chat/completion"},
	}
	raw, _ := json.Marshal(cfgMap)
	cfgPath := filepath.Join(tmp, "config.json")
	_ = os.WriteFile(cfgPath, raw, 0o600)
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load cfg: %v", err)
	}
	srv := New(cfg)
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer sk-should-not-resurrect")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("revoked config key resurrected from empty keys.json! status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestPoolCooldownSeverityNotDowngradedAndPeekHandlesStreamedQuota(t *testing.T) {
	p := pool.New(pool.Options{RateLimitCooldown: time.Minute, OverloadCooldown: 15 * time.Second})
	p.Add(pool.Key{Name: "a1", Key: "a1"})
	p.NoteQuotaExhausted("a1", 7*24*time.Hour, "quota full")
	// 并发 5xx / 429 绝不能把 7 天 coolQuota 缩短成 15s 或 60s
	p.NoteOverload("a1")
	p.NoteRateLimit("a1", time.Minute)
	p.NoteSuccess("a1")
	stats := p.Stats()
	if len(stats) != 1 || !stats[0].Cooling || stats[0].CoolLeftMS < int64((6*24*time.Hour)/time.Millisecond) {
		t.Fatalf("7-day quota cooldown was downgraded! stats=%+v", stats)
	}

	// 分块流式额度提示应完整读到恢复日期
	sseQuota := "event: CHUNK_DELTA\ndata: {\"text\":\"近 7 天免费额度已用完，\"}\n\n" +
		"event: CHUNK_DELTA\ndata: {\"text\":\"预计12月12日 20:30 恢复。\"}\n\n" +
		"event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"
	_, qMsg := peekStreamForQuota(strings.NewReader(sseQuota))
	if !strings.Contains(qMsg, "12月12日") {
		t.Fatalf("expected full streamed recovery date in quotaMsg, got %q", qMsg)
	}

	// 正常长回复开头引用「免费额度已用完」但总长 > 160 字，不得误判额度耗尽
	longNormal := "免费额度已用完提示文案可以这样写：" + strings.Repeat("这是一段完全正常的超长技术解释正文，用于验证预读器不会因为首包命中关键词就误杀正常长回答。", 6)
	b1, _ := json.Marshal(map[string]string{"text": "免费额度已用完提示文案可以这样写："})
	b2, _ := json.Marshal(map[string]string{"text": strings.TrimPrefix(longNormal, "免费额度已用完提示文案可以这样写：")})
	sseLong := "event: CHUNK_DELTA\ndata: " + string(b1) + "\n\n" +
		"event: CHUNK_DELTA\ndata: " + string(b2) + "\n\n" +
		"event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"
	r, qMsg2 := peekStreamForQuota(strings.NewReader(sseLong))
	if qMsg2 != "" || r == nil {
		t.Fatalf("long normal reply was falsely flagged as quota exhausted: %q", qMsg2)
	}

	// 验证 Pump 处理无末尾换行符的 SSE_REPLY_END + repairToolJSON 处理 \<LF> 与 "null"
	noNL := "event: CHUNK_DELTA\ndata: {\"text\":\"ok\"}\n\nevent: SSE_REPLY_END\ndata: {\"end_type\":1}"
	col := &respWholeSink{}
	if err := doubao.Pump(strings.NewReader(noNL), col); err != nil && err != io.EOF {
		t.Fatalf("pump error: %v", err)
	}
	if !col.sawFinish {
		t.Fatal("expected Pump to dispatch final SSE_REPLY_END even without trailing newline")
	}
	rawCall := "<doubao_tool_call>{\"name\":\"Bash\",\"arguments\":{\"command\":\"echo hi \\\nworld\"}}</doubao_tool_call>"
	_, parsed := doubao.ExtractToolCalls(rawCall, []doubao.ToolDef{{Name: "Bash"}}, "call_")
	if len(parsed) != 1 {
		t.Fatalf("expected repairToolJSON to repair backslash+LF, got %+v", parsed)
	}
	nullCall := `<doubao_tool_call>{"name":"Bash","arguments":"null"}</doubao_tool_call>`
	_, parsedNull := doubao.ExtractToolCalls(nullCall, []doubao.ToolDef{{Name: "Bash"}}, "call_")
	if len(parsedNull) != 1 || string(parsedNull[0].Arguments) != "{}" {
		t.Fatalf("expected stringified null arguments to normalize to {}, got %+v", parsedNull)
	}
}
