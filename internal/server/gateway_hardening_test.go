package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// OpenAI 流式完整字段：首帧 role、model、system_fingerprint、stream_options.include_usage（覆盖默认开启 agent_bridge 与关闭两种路径）。
func TestOpenAIStreamSpecAndIncludeUsage(t *testing.T) {
	for _, bridge := range []bool{true, false} {
		f := newFakeDoubao(t)
		s, _ := newAuditTestServer(t, f.srv.URL, func(cfg map[string]any) {
			b := bridge
			cfg["agent_bridge"] = map[string]any{"enabled": b}
		})

		rec := post(t, s, `{"model":"deepseek","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"你好"}]}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("bridge=%v code=%d body=%s", bridge, rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, want := range []string{
			`"role":"assistant"`,
			`"model":"deepseek"`,
			`"system_fingerprint":"fp_doubao2api"`,
			`"choices":[],"created"`,
			`"completion_tokens":`,
			"data: [DONE]",
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("bridge=%v missing %s:\n%s", bridge, want, body)
			}
		}
	}
}

// 模型后缀（-think 输出 <think> 标签；-nothink 关闭思考；-low 低强度）。
func TestModelSuffixAndThinkTag(t *testing.T) {
	f := newFakeDoubao(t)
	s, _ := newAuditTestServer(t, f.srv.URL, nil)

	rec := post(t, s, `{"model":"deepseek-think","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `\u003cthink\u003e`) && !strings.Contains(body, `<think>`) {
		t.Fatalf("expected <think> tag in stream: %s", body)
	}
	if !strings.Contains(body, `/think`) {
		t.Fatalf("expected closing </think> tag: %s", body)
	}

	rec2 := post(t, s, `{"model":"deepseek-nothink","messages":[{"role":"user","content":"hi"}]}`)
	if rec2.Code != http.StatusOK {
		t.Fatalf("nothink code=%d", rec2.Code)
	}
	rec3 := post(t, s, `{"model":"deepseek-low","messages":[{"role":"user","content":"hi"}]}`)
	if rec3.Code != http.StatusOK {
		t.Fatalf("low code=%d", rec3.Code)
	}
	f.mu.Lock()
	b2, b3 := f.bods[1], f.bods[2]
	f.mu.Unlock()
	if !strings.Contains(b2, `"reasoning_effort":"0"`) {
		t.Fatalf("-nothink should set reasoning_effort=0: %s", b2)
	}
	if !strings.Contains(b3, `"reasoning_effort":"3"`) {
		t.Fatalf("-low should set reasoning_effort=3: %s", b3)
	}
}

// Anthropic /v1/messages（流式 + 非流式 + x-api-key + thinking + 错误体）。
func TestAnthropicMessagesCompat(t *testing.T) {
	f := newFakeDoubao(t)
	s, _ := newAuditTestServer(t, f.srv.URL, nil)

	// 非流式
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{
		"model":"deepseek","max_tokens":1024,"system":"你是助手",
		"thinking":{"type":"enabled","budget_tokens":4096},
		"messages":[{"role":"user","content":[{"type":"text","text":"你好"}]}]
	}`))
	req.Header.Set("x-api-key", "sk-down")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("anthropic non-stream code=%d body=%s", rec.Code, rec.Body.String())
	}
	var out struct {
		Type       string `json:"type"`
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			Thinking string `json:"thinking"`
		} `json:"content"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("parse anthropic: %v", err)
	}
	if out.Type != "message" || out.StopReason != "end_turn" || len(out.Content) != 2 {
		t.Fatalf("unexpected anthropic resp: %+v", out)
	}

	// 流式
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{
		"model":"deepseek","stream":true,"max_tokens":1024,
		"messages":[{"role":"user","content":"你好"}]
	}`))
	req2.Header.Set("x-api-key", "sk-down")
	rec2 := httptest.NewRecorder()
	s.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("anthropic stream code=%d", rec2.Code)
	}
	body := rec2.Body.String()
	for _, want := range []string{
		"event: message_start",
		"event: content_block_start",
		`"type":"thinking_delta"`,
		`"type":"text_delta"`,
		"event: content_block_stop",
		"event: message_delta",
		"event: message_stop",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("anthropic stream missing %s:\n%s", want, body)
		}
	}

	// 未鉴权返回 Anthropic 错误体
	req3 := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"deepseek","messages":[{"role":"user","content":"hi"}]}`))
	rec3 := httptest.NewRecorder()
	s.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusUnauthorized || !strings.Contains(rec3.Body.String(), `"authentication_error"`) {
		t.Fatalf("anthropic auth err: code=%d body=%s", rec3.Code, rec3.Body.String())
	}
}

// Anthropic max_tokens 预算限制：流式与非流式均截断输出并返回 stop_reason="max_tokens"。
func TestAnthropicMaxTokensEnforcement(t *testing.T) {
	f := newFakeDoubao(t)
	s, _ := newAuditTestServer(t, f.srv.URL, nil)

	// 非流式：max_tokens=2 → 截断并返回 stop_reason="max_tokens"
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{
		"model":"deepseek","max_tokens":2,
		"messages":[{"role":"user","content":"你好"}]
	}`))
	req.Header.Set("x-api-key", "sk-down")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("non-stream max_tokens code=%d body=%s", rec.Code, rec.Body.String())
	}
	var out struct {
		StopReason string `json:"stop_reason"`
		Usage      struct {
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if out.StopReason != "max_tokens" || out.Usage.OutputTokens > 2 {
		t.Fatalf("expected stop_reason=max_tokens & output_tokens<=2, got %+v (body=%s)", out, rec.Body.String())
	}

	// 流式：max_tokens=3 → 截断并在 message_delta 返回 stop_reason="max_tokens"
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{
		"model":"deepseek","stream":true,"max_tokens":3,
		"messages":[{"role":"user","content":"你好"}]
	}`))
	req2.Header.Set("x-api-key", "sk-down")
	rec2 := httptest.NewRecorder()
	s.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("stream max_tokens code=%d", rec2.Code)
	}
	body := rec2.Body.String()
	if !strings.Contains(body, `"stop_reason":"max_tokens"`) {
		t.Fatalf("stream expected stop_reason=max_tokens:\n%s", body)
	}
	if strings.Contains(body, "我是豆包。") {
		t.Fatalf("stream should truncate before full reply:\n%s", body)
	}
}

// Anthropic 上游中途断流：流内下发 event: error，不得误报 end_turn / message_stop。
func TestAnthropicUpstreamMidStreamDrop(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Fatal("ResponseWriter does not support Hijacker")
		}
		conn, bw, err := hj.Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		// 发送 chunked 响应头 + 一帧合法正文，然后不等终止块直接强关底层 TCP 连接模拟断流
		_, _ = bw.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
		frame := "event: CHUNK_DELTA\ndata: {\"text\":\"前半段\"}\n\n"
		_, _ = fmt.Fprintf(bw, "%x\r\n%s\r\n", len(frame), frame)
		_ = bw.Flush()
		_ = conn.Close()
	}))
	defer srv.Close()

	s, _ := newAuditTestServer(t, srv.URL, nil)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{
		"model":"deepseek","stream":true,"max_tokens":1024,
		"messages":[{"role":"user","content":"hi"}]
	}`))
	req.Header.Set("x-api-key", "sk-down")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)

	body := rec.Body.String()
	if !strings.Contains(body, "前半段") {
		t.Fatalf("expected partial text before drop:\n%s", body)
	}
	if !strings.Contains(body, "event: error") || !strings.Contains(body, `"type":"api_error"`) {
		t.Fatalf("expected event: error on mid-stream drop:\n%s", body)
	}
	if strings.Contains(body, `"stop_reason":"end_turn"`) || strings.Contains(body, "event: message_stop") {
		t.Fatalf("must NOT emit end_turn/message_stop after mid-stream drop:\n%s", body)
	}
}

// Anthropic 上游正常 EOF 但缺少 SSE_REPLY_END（例如反代提前关闭流）：流式下发 event: error，非流式返回 502。
func TestAnthropicUpstreamPrematureEOF(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"前半段\"}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		// 正常返回（传输层干净 EOF），但不发送 SSE_REPLY_END
	}))
	defer srv.Close()

	s, _ := newAuditTestServer(t, srv.URL, nil)

	// 流式：流内返回 event: error，不得误报 end_turn / message_stop
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{
		"model":"deepseek","stream":true,"max_tokens":1024,
		"messages":[{"role":"user","content":"hi"}]
	}`))
	req.Header.Set("x-api-key", "sk-down")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)

	body := rec.Body.String()
	if !strings.Contains(body, "前半段") {
		t.Fatalf("expected partial text before premature EOF:\n%s", body)
	}
	if !strings.Contains(body, "event: error") || !strings.Contains(body, `"type":"api_error"`) {
		t.Fatalf("expected event: error on premature EOF without SSE_REPLY_END:\n%s", body)
	}
	if strings.Contains(body, `"stop_reason":"end_turn"`) || strings.Contains(body, "event: message_stop") {
		t.Fatalf("must NOT emit end_turn/message_stop on premature EOF:\n%s", body)
	}

	// 非流式：返回 502 Anthropic api_error，不得返回 200 end_turn
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{
		"model":"deepseek","stream":false,"max_tokens":1024,
		"messages":[{"role":"user","content":"hi"}]
	}`))
	req2.Header.Set("x-api-key", "sk-down")
	rec2 := httptest.NewRecorder()
	s.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusBadGateway || !strings.Contains(rec2.Body.String(), `"type":"api_error"`) {
		t.Fatalf("non-stream premature EOF expected 502 api_error, got code=%d body=%s", rec2.Code, rec2.Body.String())
	}
}

// CORS 预检、/v1/models/{id}、enabled=false 过滤与 JSON 404。
func TestCORSModelByIDAndNotFound(t *testing.T) {
	f := newFakeDoubao(t)
	disabled := false
	s, _ := newAuditTestServer(t, f.srv.URL, func(cfg map[string]any) {
		cfg["models"] = []string{"doubao", "deepseek", "hidden-model"}
		cfg["model_aliases"] = map[string]string{"doubao": "9", "deepseek": "person-deepseek-v4-1-flash-261017", "hidden-model": "person-hidden"}
		cfg["model_params"] = map[string]any{"hidden-model": map[string]any{"enabled": disabled}}
	})

	pre := httptest.NewRequest(http.MethodOptions, "/v1/messages", nil)
	pre.Header.Set("Origin", "https://app.example.com")
	pre.Header.Set("Access-Control-Request-Method", "POST")
	recPre := httptest.NewRecorder()
	s.ServeHTTP(recPre, pre)
	if recPre.Code != http.StatusNoContent || recPre.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("cors preflight: code=%d hdr=%v", recPre.Code, recPre.Header())
	}

	mReq := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	mReq.Header.Set("Authorization", "Bearer sk-down")
	mRec := httptest.NewRecorder()
	s.ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK || strings.Contains(mRec.Body.String(), "hidden-model") {
		t.Fatalf("/v1/models should hide disabled model: code=%d body=%s", mRec.Code, mRec.Body.String())
	}

	idReq := httptest.NewRequest(http.MethodGet, "/v1/models/deepseek", nil)
	idReq.Header.Set("Authorization", "Bearer sk-down")
	idRec := httptest.NewRecorder()
	s.ServeHTTP(idRec, idReq)
	if idRec.Code != http.StatusOK || !strings.Contains(idRec.Body.String(), `"id":"deepseek"`) {
		t.Fatalf("modelByID: code=%d body=%s", idRec.Code, idRec.Body.String())
	}

	nfReq := httptest.NewRequest(http.MethodGet, "/v1/not-a-route", nil)
	nfRec := httptest.NewRecorder()
	s.ServeHTTP(nfRec, nfReq)
	if nfRec.Code != http.StatusNotFound || !strings.Contains(nfRec.Body.String(), `"not_found"`) {
		t.Fatalf("notFound: code=%d body=%s", nfRec.Code, nfRec.Body.String())
	}
}
