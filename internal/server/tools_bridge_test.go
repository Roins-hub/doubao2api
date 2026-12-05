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
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1,\"msg_finish_attr\":{\"brief\":\"\"}}\n\n"))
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
