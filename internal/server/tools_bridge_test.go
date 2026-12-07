package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"doubao2api/internal/config"
)

func newMockToolServer(t *testing.T, mockReply string) *Server {
	return newMockToolServerWithBrief(t, mockReply, "")
}

func newMockToolServerWithBrief(t *testing.T, mockReply, brief string) *Server {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		ack := `event: SSE_ACK` + "\n" + `data: {"ack_client_meta":{"conversation_id":"conv-tool-1","section_id":"sec-1"}}` + "\n\n"
		_, _ = w.Write([]byte(ack))
		runes := []rune(mockReply)
		for i := 0; i < len(runes); i += 7 {
			end := i + 7
			if end > len(runes) {
				end = len(runes)
			}
			b, _ := json.Marshal(map[string]string{"text": string(runes[i:end])})
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		}
		endPayload, _ := json.Marshal(map[string]any{
			"end_type":        1,
			"msg_finish_attr": map[string]string{"brief": brief},
		})
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: " + string(endPayload) + "\n\n"))
	}))
	t.Cleanup(upstream.Close)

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
		Accounts: []config.Account{{
			Name:       "acc-1",
			Cookie:     "sessionid=test",
			DeviceID:   "12345",
			LocalAppID: "582478",
		}},
	}
	cfg.WorkMode.Enabled = true
	cfg.AgentBridge.Enabled = &f
	cfg.Upstream.ChatURL = upstream.URL
	cfg.Upstream.TimeoutSeconds = 10
	cfg.Upstream.HeartbeatSeconds = 30
	cfg.Upstream.FlattenHistory = true
	return New(cfg)
}

func TestToolBridgeOpenAIAnthropicResponses(t *testing.T) {
	mockOut := "好的，马上调用工具。\n<doubao_tool_call>\n{\"name\":\"mcp__fs__read_file\",\"arguments\":{\"path\":\"README.md\"}}\n</doubao_tool_call>"
	srv := newMockToolServer(t, mockOut)

	// 1. OpenAI /v1/chat/completions (streaming)
	oaBody := `{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"读 README"}],"tools":[{"type":"function","function":{"name":"mcp__fs__read_file","description":"Read file","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(oaBody))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("openai status=%d body=%s", w.Code, w.Body.String())
	}
	oaResp := w.Body.String()
	if !strings.Contains(oaResp, `"tool_calls"`) || !strings.Contains(oaResp, `mcp__fs__read_file`) || !strings.Contains(oaResp, `"finish_reason":"tool_calls"`) {
		t.Fatalf("openai missing tool_calls: %s", oaResp)
	}
	if strings.Contains(oaResp, `<doubao_tool_call>`) {
		t.Fatalf("openai leaked raw tag: %s", oaResp)
	}

	// 2. Anthropic /v1/messages (streaming — Claude Code)
	anBody := `{"model":"minimax-m4","max_tokens":1024,"stream":true,"messages":[{"role":"user","content":"读 README"}],"tools":[{"name":"mcp__fs__read_file","description":"Read file","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(anBody))
	req2.Header.Set("x-api-key", "tok-test")
	w2 := httptest.NewRecorder()
	srv.ServeHTTP(w2, req2)
	if w2.Code != http.StatusOK {
		t.Fatalf("anthropic status=%d body=%s", w2.Code, w2.Body.String())
	}
	anResp := w2.Body.String()
	if !strings.Contains(anResp, `"type":"tool_use"`) || !strings.Contains(anResp, `mcp__fs__read_file`) || !strings.Contains(anResp, `"stop_reason":"tool_use"`) {
		t.Fatalf("anthropic missing tool_use: %s", anResp)
	}
	if strings.Contains(anResp, `<doubao_tool_call>`) {
		t.Fatalf("anthropic leaked raw tag: %s", anResp)
	}

	// 3. OpenAI Responses /v1/responses (streaming — Codex CLI)
	rsBody := `{"model":"minimax-m4","stream":true,"input":"读 README","tools":[{"type":"function","name":"mcp__fs__read_file","description":"Read file","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}]}`
	req3 := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(rsBody))
	req3.Header.Set("Authorization", "Bearer tok-test")
	w3 := httptest.NewRecorder()
	srv.ServeHTTP(w3, req3)
	if w3.Code != http.StatusOK {
		t.Fatalf("responses status=%d body=%s", w3.Code, w3.Body.String())
	}
	rsResp := w3.Body.String()
	if !strings.Contains(rsResp, `"type":"function_call"`) || !strings.Contains(rsResp, `mcp__fs__read_file`) || !strings.Contains(rsResp, `response.function_call_arguments.done`) || !strings.Contains(rsResp, `response.completed`) {
		t.Fatalf("responses missing function_call events: %s", rsResp)
	}
	if strings.Contains(rsResp, `<doubao_tool_call>`) {
		t.Fatalf("responses leaked raw tag: %s", rsResp)
	}
}

func TestToolBridgePureToolCallDoesNotLeakBrief(t *testing.T) {
	mockOut := `<doubao_tool_call>{"name": "workspace_shell", "arguments": {"command": "ls -la /root/ && find /root -maxdepth 3 -name '*.html'"}}</doubao_tool_call>`
	// 模拟豆包 SSE_REPLY_END 下发的自动截断且剥离了标签的 brief 摘要
	leakedBrief := `{"name": "workspace_shell", "arguments": {"command": "ls -la /root/ && find /root -maxdepth 3 -name`
	srv := newMockToolServerWithBrief(t, mockOut, leakedBrief)

	// 1. Responses streaming
	rsBody := `{"model":"minimax-m4","stream":true,"input":"查看文件","tools":[{"type":"function","name":"workspace_shell","description":"Run shell","parameters":{"type":"object","properties":{"command":{"type":"string"}}}}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(rsBody))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("responses status=%d body=%s", w.Code, w.Body.String())
	}
	rsResp := w.Body.String()
	if strings.Contains(rsResp, "response.output_text.delta") {
		t.Fatalf("responses leaked brief as text delta on pure tool call: %s", rsResp)
	}
	if !strings.Contains(rsResp, `"type":"function_call"`) || !strings.Contains(rsResp, `workspace_shell`) {
		t.Fatalf("responses missing function_call: %s", rsResp)
	}

	// 2. Anthropic streaming
	anBody := `{"model":"minimax-m4","max_tokens":1024,"stream":true,"messages":[{"role":"user","content":"查看文件"}],"tools":[{"name":"workspace_shell","description":"Run shell","input_schema":{"type":"object","properties":{"command":{"type":"string"}}}}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(anBody))
	req2.Header.Set("x-api-key", "tok-test")
	w2 := httptest.NewRecorder()
	srv.ServeHTTP(w2, req2)
	if w2.Code != http.StatusOK {
		t.Fatalf("anthropic status=%d body=%s", w2.Code, w2.Body.String())
	}
	anResp := w2.Body.String()
	if strings.Contains(anResp, `"type":"text_delta"`) {
		t.Fatalf("anthropic leaked brief as text_delta on pure tool call: %s", anResp)
	}
	if !strings.Contains(anResp, `"type":"tool_use"`) || !strings.Contains(anResp, `workspace_shell`) {
		t.Fatalf("anthropic missing tool_use: %s", anResp)
	}

	// 3. OpenAI Chat Completions streaming
	oaBody := `{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"查看文件"}],"tools":[{"type":"function","function":{"name":"workspace_shell","description":"Run shell","parameters":{"type":"object","properties":{"command":{"type":"string"}}}}}]}`
	req3 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(oaBody))
	req3.Header.Set("Authorization", "Bearer tok-test")
	w3 := httptest.NewRecorder()
	srv.ServeHTTP(w3, req3)
	if w3.Code != http.StatusOK {
		t.Fatalf("openai status=%d body=%s", w3.Code, w3.Body.String())
	}
	oaResp := w3.Body.String()
	if strings.Contains(oaResp, `"content":"{\"name\"`) {
		t.Fatalf("openai leaked brief as content on pure tool call: %s", oaResp)
	}
	if !strings.Contains(oaResp, `"finish_reason":"tool_calls"`) || !strings.Contains(oaResp, `workspace_shell`) {
		t.Fatalf("openai missing tool_calls: %s", oaResp)
	}
}

func TestToolBridgeDefaultAgentBridgeOpenAIStream(t *testing.T) {
	// 使用默认配置（AgentBridge.Enabled == nil，即默认开启 agent_bridge）：
	// 当 OpenAI 流式请求携带客户端 tools 时，必须走新的通用工具桥接与 ToolStreamFilter，而非被旧 agent 分支跳过。
	mockOut := `<doubao_tool_call>{"name":"mcp__fs__read_file","arguments":{"path":"README.md"}}</doubao_tool_call>`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		b, _ := json.Marshal(map[string]string{"text": mockOut})
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1,\"msg_finish_attr\":{\"brief\":\"\"}}\n\n"))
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
		Accounts:     []config.Account{{Name: "acc-1", Cookie: "sessionid=test", DeviceID: "12345"}},
	}
	cfg.WorkMode.Enabled = true
	// 注意：保持 cfg.AgentBridge.Enabled == nil（默认开启）
	cfg.Upstream.ChatURL = upstream.URL
	cfg.Upstream.TimeoutSeconds = 10
	cfg.Upstream.HeartbeatSeconds = 30
	srv := New(cfg)

	oaBody := `{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"读 README"}],"tools":[{"type":"function","function":{"name":"mcp__fs__read_file","description":"Read file","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(oaBody))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	resp := w.Body.String()
	if !strings.Contains(resp, `"tool_calls"`) || !strings.Contains(resp, `mcp__fs__read_file`) || !strings.Contains(resp, `"finish_reason":"tool_calls"`) {
		t.Fatalf("default config openai stream bypassed tool bridge: %s", resp)
	}
	if strings.Contains(resp, `<doubao_tool_call>`) {
		t.Fatalf("leaked raw tag: %s", resp)
	}
}
