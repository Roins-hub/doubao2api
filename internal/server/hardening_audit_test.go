package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestAgentToolsOnlySentForAgentBridgeRequests(t *testing.T) {
	var mu sync.Mutex
	var captured []string

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/alice/office/tool_local/") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"data":{"msgs":[]}}`))
			return
		}
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		captured = append(captured, string(raw))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = w.Write([]byte("event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-1\",\"section_id\":\"sec-1\"}}\n\n"))
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"ok\"}\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1,\"msg_finish_attr\":{\"brief\":\"ok\"}}\n\n"))
	}))
	defer up.Close()

	// agent_bridge.enabled 未显式设置 -> 默认开启
	srv := newTestServer(t, up.URL)
	srv.agentPeekTimeout = 50 * time.Millisecond

	cases := []struct {
		name           string
		path           string
		body           string
		wantAgentTools bool
	}{
		{
			name:           "responses_no_tools",
			path:           "/v1/responses",
			body:           `{"model":"minimax-m4","stream":false,"input":"你好"}`,
			wantAgentTools: false,
		},
		{
			name:           "messages_no_tools",
			path:           "/v1/messages",
			body:           `{"model":"minimax-m4","max_tokens":64,"stream":false,"messages":[{"role":"user","content":"你好"}]}`,
			wantAgentTools: false,
		},
		{
			name:           "chat_nonstream_no_tools",
			path:           "/v1/chat/completions",
			body:           `{"model":"minimax-m4","stream":false,"messages":[{"role":"user","content":"你好"}]}`,
			wantAgentTools: false,
		},
		{
			name:           "admin_account_test",
			path:           "/admin/accounts/test",
			body:           `{"name":"a1","model":"doubao","prompt":"你好"}`,
			wantAgentTools: false,
		},
		{
			name:           "chat_stream_no_tools_uses_agent_bridge",
			path:           "/v1/chat/completions",
			body:           `{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"你好"}]}`,
			wantAgentTools: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mu.Lock()
			before := len(captured)
			mu.Unlock()

			req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			if strings.HasPrefix(tc.path, "/admin/") {
				req.RemoteAddr = "127.0.0.1:12345"
			} else {
				req.Header.Set("Authorization", "Bearer sk-down")
			}
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}

			mu.Lock()
			if len(captured) <= before {
				mu.Unlock()
				t.Fatalf("upstream did not receive request")
			}
			upBody := captured[len(captured)-1]
			mu.Unlock()

			hasAgentParam := strings.Contains(upBody, "agent_task_param") || strings.Contains(upBody, "deferred-sandbox-")
			if hasAgentParam != tc.wantAgentTools {
				t.Fatalf("hasAgentParam=%v want=%v body=%s", hasAgentParam, tc.wantAgentTools, truncate(upBody, 400))
			}
		})
	}
}

func TestAnthropicMaxTokensToolUseAndExtractionOrder(t *testing.T) {
	toolPayload := `<doubao_tool_call>{"name":"Bash","arguments":{"command":"echo a very long shell command that definitely exceeds a tiny token budget"}}</doubao_tool_call>`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		b, _ := json.Marshal(map[string]string{"text": toolPayload})
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	}))
	defer up.Close()

	srv := newTestServer(t, up.URL)
	toolsJSON := `[{"name":"Bash","description":"run shell","input_schema":{"type":"object","properties":{"command":{"type":"string"}}}}]`

	// 1. 非流式纯工具调用超预算：不应泄漏 <doubao_tool_call> 文本，也不应输出超限 tool_use
	body1 := `{"model":"minimax-m4","max_tokens":10,"stream":false,"tools":` + toolsJSON + `,"messages":[{"role":"user","content":"执行命令"}]}`
	req1 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(body1))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("x-api-key", "sk-down")
	w1 := httptest.NewRecorder()
	srv.ServeHTTP(w1, req1)
	if w1.Code != http.StatusOK {
		t.Fatalf("non-stream over-budget status=%d body=%s", w1.Code, w1.Body.String())
	}
	if strings.Contains(w1.Body.String(), "<doubao_tool_call>") {
		t.Fatalf("non-stream leaked raw tool tag when truncated: %s", w1.Body.String())
	}
	var resp1 struct {
		StopReason string           `json:"stop_reason"`
		Content    []map[string]any `json:"content"`
		Usage      struct {
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(w1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("unmarshal resp1: %v", err)
	}
	if resp1.StopReason != "max_tokens" {
		t.Fatalf("expected stop_reason=max_tokens, got %q", resp1.StopReason)
	}
	for _, blk := range resp1.Content {
		if blk["type"] == "tool_use" {
			t.Fatalf("over-budget tool_use must not be emitted: %+v", blk)
		}
	}
	if resp1.Usage.OutputTokens <= 0 || resp1.Usage.OutputTokens > 10 {
		t.Fatalf("expected 0 < output_tokens <= 10, got %d", resp1.Usage.OutputTokens)
	}

	// 2. 流式纯工具调用超预算：stop_reason=max_tokens，不输出 tool_use，output_tokens 非零且 <= 10
	body2 := `{"model":"minimax-m4","max_tokens":10,"stream":true,"tools":` + toolsJSON + `,"messages":[{"role":"user","content":"执行命令"}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(body2))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("x-api-key", "sk-down")
	w2 := httptest.NewRecorder()
	srv.ServeHTTP(w2, req2)
	if w2.Code != http.StatusOK {
		t.Fatalf("stream over-budget status=%d body=%s", w2.Code, w2.Body.String())
	}
	sse := w2.Body.String()
	if strings.Contains(sse, `"type":"tool_use"`) {
		t.Fatalf("stream must not emit over-budget tool_use:\n%s", sse)
	}
	if !strings.Contains(sse, `"stop_reason":"max_tokens"`) {
		t.Fatalf("stream expected stop_reason=max_tokens:\n%s", sse)
	}
	foundDelta := false
	for _, line := range strings.Split(sse, "\n") {
		if strings.HasPrefix(line, "data: ") && strings.Contains(line, `"type":"message_delta"`) {
			var md struct {
				Usage struct {
					OutputTokens int `json:"output_tokens"`
				} `json:"usage"`
			}
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &md); err != nil {
				t.Fatalf("unmarshal message_delta: %v", err)
			}
			if md.Usage.OutputTokens <= 0 || md.Usage.OutputTokens > 10 {
				t.Fatalf("stream message_delta expected 0 < output_tokens <= 10, got %d", md.Usage.OutputTokens)
			}
			foundDelta = true
		}
	}
	if !foundDelta {
		t.Fatalf("missing message_delta event:\n%s", sse)
	}

	// 3. 预算充足的纯工具调用：正常输出 tool_use 且 output_tokens > 0
	body3 := `{"model":"minimax-m4","max_tokens":200,"stream":false,"tools":` + toolsJSON + `,"messages":[{"role":"user","content":"执行命令"}]}`
	req3 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(body3))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("x-api-key", "sk-down")
	w3 := httptest.NewRecorder()
	srv.ServeHTTP(w3, req3)
	if w3.Code != http.StatusOK {
		t.Fatalf("in-budget status=%d body=%s", w3.Code, w3.Body.String())
	}
	var resp3 struct {
		StopReason string           `json:"stop_reason"`
		Content    []map[string]any `json:"content"`
		Usage      struct {
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(w3.Body.Bytes(), &resp3); err != nil {
		t.Fatalf("unmarshal resp3: %v", err)
	}
	if resp3.StopReason != "tool_use" || len(resp3.Content) != 1 || resp3.Content[0]["type"] != "tool_use" {
		t.Fatalf("expected tool_use response, got %+v", resp3)
	}
	if resp3.Usage.OutputTokens <= 0 {
		t.Fatalf("expected positive output_tokens for tool_use, got %d", resp3.Usage.OutputTokens)
	}
}

func TestWholeOutPrematureEOFAndResponsesCORSAndValidation(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		// 故意不发 SSE_REPLY_END 直接断开
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"半截内容\"}\n\n"))
	}))
	defer up.Close()

	srv := newTestServer(t, up.URL)

	// 1. 非流式 OpenAI /v1/chat/completions 遇到无 SSE_REPLY_END 的提前 EOF 必须返回 502
	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":false,"messages":[{"role":"user","content":"你好"}]}`))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("Authorization", "Bearer sk-down")
	w1 := httptest.NewRecorder()
	srv.ServeHTTP(w1, req1)
	if w1.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on premature EOF without SSE_REPLY_END, got %d body=%s", w1.Code, w1.Body.String())
	}

	// 2. /responses 预检请求应支持 CORS
	req2 := httptest.NewRequest(http.MethodOptions, "/responses", nil)
	req2.Header.Set("Origin", "https://example.com")
	req2.Header.Set("Access-Control-Request-Method", "POST")
	w2 := httptest.NewRecorder()
	srv.ServeHTTP(w2, req2)
	if w2.Code != http.StatusNoContent || w2.Header().Get("Access-Control-Allow-Origin") == "" {
		t.Fatalf("expected CORS 204 on /responses, got %d headers=%v", w2.Code, w2.Header())
	}

	// 3. /v1/responses 负数 max_output_tokens 返回 400
	req3 := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"minimax-m4","max_output_tokens":-1,"input":"hi"}`))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("Authorization", "Bearer sk-down")
	w3 := httptest.NewRecorder()
	srv.ServeHTTP(w3, req3)
	if w3.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on negative max_output_tokens, got %d body=%s", w3.Code, w3.Body.String())
	}
}

func TestPeekStreamForQuotaTimedCloseUnblocksReader(t *testing.T) {
	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write([]byte("event: SSE_ACK\ndata: {}\n\n"))
		_, _ = pw.Write([]byte("event: HEARTBEAT\ndata: {}\n\n"))
		// 保持打开模拟阻塞流
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	r, quota := peekStreamForQuotaTimed(ctx, pr, 20*time.Millisecond)
	if quota != "" {
		t.Fatalf("unexpected quota: %q", quota)
	}
	closer, ok := r.(io.Closer)
	if !ok {
		t.Fatalf("expected returned reader to implement io.Closer")
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("close error: %v", err)
	}
	_ = pw.Close()
}
