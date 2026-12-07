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
	"sync"
	"testing"
	"time"

	"doubao2api/internal/config"
)

func TestAgentBridgeToolPollBeforeTextDoesNotDeadlock(t *testing.T) {
	// 模拟上游在 /chat/completion 仅发 SSE_ACK 后挂起，等待 /alice/office/tool_local/upload_tool_call_result
	// 收到内部工具（local.workspace.apply）回填后，才输出正文与 SSE_REPLY_END。
	// 若 forwardAgentWithTools 在 peekStreamForQuota 之后才启动 agentPoll，此处必然永久卡死。
	toolUploaded := make(chan struct{})
	var uploadOnce sync.Once
	var ackServed sync.Once

	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		_, _ = w.Write([]byte("event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-agent-1\",\"section_id\":\"sec-1\"}}\n\n"))
		if fl != nil {
			fl.Flush()
		}
		select {
		case <-toolUploaded:
		case <-r.Context().Done():
			return
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for tool upload before text")
			return
		}
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"工具回填后的正文输出\"}\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1,\"msg_finish_attr\":{\"brief\":\"工具回填后的正文输出\"}}\n\n"))
		if fl != nil {
			fl.Flush()
		}
	})
	mux.HandleFunc("/alice/office/tool_local/msg/ack", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		served := false
		ackServed.Do(func() { served = true })
		if !served {
			_, _ = w.Write([]byte(`{"data":{"msgs":[]}}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"msgs": []any{
					map[string]any{
						"body": map[string]any{
							"cmd_call": map[string]any{
								"id":    "ws_call_1",
								"name":  "local.workspace.apply",
								"input": `{"operations":[]}`,
								"agent_meta": map[string]any{
									"msg_id":     "msg-ws-1",
									"sandbox_id": "sb-test-1",
								},
							},
						},
					},
				},
			},
		})
	})
	mux.HandleFunc("/alice/office/tool_local/upload_tool_call_result", func(w http.ResponseWriter, r *http.Request) {
		uploadOnce.Do(func() { close(toolUploaded) })
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0}`))
	})
	mux.HandleFunc("/alice/office/tool_local/msg/complete", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":0}`))
	})

	upstream := httptest.NewServer(mux)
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
		Accounts:     []config.Account{{Name: "acc-1", Cookie: "sessionid=test", DeviceID: "dev-1"}},
	}
	cfg.WorkMode.Enabled = true
	cfg.WorkMode.Workspace = filepath.Join(tmp, "ws")
	// 保持默认 AgentBridge.Enabled == nil（默认开启）
	cfg.Upstream.ChatURL = upstream.URL + "/chat/completion"
	cfg.Upstream.TimeoutSeconds = 10
	cfg.Upstream.HeartbeatSeconds = 30
	srv := New(cfg)
	srv.agentPeekTimeout = 2 * time.Second

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"开始任务"}]}`))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "工具回填后的正文输出") {
		t.Fatalf("expected post-tool text output, got: %s", w.Body.String())
	}
}

func TestAgentBridgeIDEToolCallCancelsQuotaPeek(t *testing.T) {
	// 上游只发 SSE_ACK 不输出正文，同时下发 IDE 工具（Bash）：
	// 验证 agentPoll 命中后立刻取消预读并返回 OpenAI tool_calls，不会卡死。
	var ackServed sync.Once
	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		_, _ = w.Write([]byte("event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-ide-1\",\"section_id\":\"sec-1\"}}\n\n"))
		if fl != nil {
			fl.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})
	mux.HandleFunc("/alice/office/tool_local/msg/ack", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		served := false
		ackServed.Do(func() { served = true })
		if !served {
			_, _ = w.Write([]byte(`{"data":{"msgs":[]}}`))
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"msgs": []any{
					map[string]any{
						"body": map[string]any{
							"cmd_call": map[string]any{
								"id":    "call_bash_1",
								"name":  "Bash",
								"input": `{"command":"pwd"}`,
								"agent_meta": map[string]any{
									"msg_id":     "msg-bash-1",
									"sandbox_id": "sb-test-2",
								},
							},
						},
					},
				},
			},
		})
	})

	upstream := httptest.NewServer(mux)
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
		Accounts:     []config.Account{{Name: "acc-1", Cookie: "sessionid=test", DeviceID: "dev-2"}},
	}
	cfg.WorkMode.Enabled = true
	cfg.Upstream.ChatURL = upstream.URL + "/chat/completion"
	cfg.Upstream.TimeoutSeconds = 10
	cfg.Upstream.HeartbeatSeconds = 30
	srv := New(cfg)
	srv.agentPeekTimeout = 5 * time.Second

	t0 := time.Now()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"查目录"}]}`))
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if time.Since(t0) > 4*time.Second {
		t.Fatalf("took too long (%s), peek was not cancelled by agentPoll", time.Since(t0))
	}
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	body := w.Body.String()
	if !strings.Contains(body, `"tool_calls"`) || !strings.Contains(body, `"name":"Bash"`) || !strings.Contains(body, `"finish_reason":"tool_calls"`) {
		t.Fatalf("expected IDE Bash tool_calls, got: %s", body)
	}
}

func TestAgentBridgeQuotaFailoverCancelsHungPoll(t *testing.T) {
	ackStarted := make(chan struct{})
	ackCanceled := make(chan struct{})
	var startOnce, cancelOnce sync.Once

	mux := http.NewServeMux()
	mux.HandleFunc("/alice/office/tool_local/msg/ack", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		if strings.Contains(r.Header.Get("Cookie"), "sessionid=acct1") {
			startOnce.Do(func() { close(ackStarted) })
			// 模拟旧账号的轮询 HTTP 请求长时间挂起，直到请求上下文被取消才返回
			<-r.Context().Done()
			cancelOnce.Do(func() { close(ackCanceled) })
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"msgs":[]}}`))
	})
	mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		if fl != nil {
			fl.Flush()
		}
		if strings.Contains(r.Header.Get("Cookie"), "sessionid=acct1") {
			// 等待旧账号的 agentAck 请求确已发出并挂起，再返回额度耗尽提示
			select {
			case <-ackStarted:
			case <-time.After(2 * time.Second):
				t.Errorf("agentAck was not started before quota event")
			}
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"免费额度已用完，预计12月12日 20:30 恢复\"}\n\n"))
			_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
			if fl != nil {
				fl.Flush()
			}
			return
		}
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"切号后正常回复\"}\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
	})

	upstream := httptest.NewServer(mux)
	defer upstream.Close()

	tmp := t.TempDir()
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_POOL_STATE", filepath.Join(tmp, "pool_state.json"))

	cfgMap := map[string]any{
		"listen":   "127.0.0.1:0",
		"api_keys": []string{"sk-test"},
		"accounts": []map[string]any{
			{"name": "acct1", "cookie": "sessionid=acct1", "device_id": "dev-1", "priority": 1},
			{"name": "acct2", "cookie": "sessionid=acct2", "device_id": "dev-2", "priority": 2},
		},
		"default_model": "minimax-m4",
		"work_mode":     map[string]any{"enabled": true},
		"upstream": map[string]any{
			"chat_url":          upstream.URL + "/chat/completion",
			"heartbeat_seconds": 30,
			"timeout_seconds":   10, // 若未取消 pollCtx，挂起的 agentAck 会拖慢整整 10 秒
		},
		"pool": map[string]any{"deterministic": true, "sticky_ttl": "1m"},
	}
	rawCfg, _ := json.Marshal(cfgMap)
	cfgPath := filepath.Join(tmp, "config.json")
	if err := os.WriteFile(cfgPath, rawCfg, 0o600); err != nil {
		t.Fatalf("write cfg: %v", err)
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("load cfg: %v", err)
	}
	srv := New(cfg)
	srv.agentPeekTimeout = 2 * time.Second

	start := time.Now()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"你好"}]}`))
	req.Header.Set("Authorization", "Bearer sk-test")
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	elapsed := time.Since(start)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 after failover, got %d body=%s", w.Code, w.Body.String())
	}
	if w.Header().Get("X-Doubao-Account") != "acct2" {
		t.Fatalf("expected failover to acct2, got %q", w.Header().Get("X-Doubao-Account"))
	}
	if !strings.Contains(w.Body.String(), "切号后正常回复") {
		t.Fatalf("unexpected body:\n%s", w.Body.String())
	}
	select {
	case <-ackCanceled:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected hung agentAck HTTP request to be canceled immediately on quota failover")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("failover took too long (%s), hung agentPoll was likely not canceled promptly", elapsed)
	}
}

func TestDefaultAgentBridgeMaxTokensAndPrematureEOF(t *testing.T) {
	newDefaultSrv := func(t *testing.T, upstreamURL string) *Server {
		t.Helper()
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
			Accounts:     []config.Account{{Name: "acc-1", Cookie: "sessionid=test", DeviceID: "dev-def"}},
		}
		cfg.WorkMode.Enabled = true
		// 显式保持 AgentBridge.Enabled == nil（默认开启），验证默认配置下的 /v1/chat/completions 流式路径
		cfg.Upstream.ChatURL = upstreamURL + "/chat/completion"
		cfg.Upstream.TimeoutSeconds = 10
		cfg.Upstream.HeartbeatSeconds = 30
		srv := New(cfg)
		srv.agentPeekTimeout = 200 * time.Millisecond
		return srv
	}

	t.Run("enforces_max_tokens_and_max_completion_tokens", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("/alice/office/tool_local/msg/ack", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"msgs":[]}}`))
		})
		mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			longText := strings.Repeat("这是一段非常长的流式输出内容用于验证截断预算", 20)
			b, _ := json.Marshal(map[string]string{"text": longText})
			_, _ = w.Write([]byte("event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-mt-1\",\"section_id\":\"s1\"}}\n\n"))
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: " + string(b) + "\n\n"))
			_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1}\n\n"))
		})
		upstream := httptest.NewServer(mux)
		defer upstream.Close()
		srv := newDefaultSrv(t, upstream.URL)

		for _, field := range []string{"max_tokens", "max_completion_tokens"} {
			payload := `{"model":"minimax-m4","stream":true,"` + field + `":10,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"写一段很长的话"}]}`
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(payload))
			req.Header.Set("Authorization", "Bearer tok-test")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)

			if w.Code != http.StatusOK {
				t.Fatalf("%s: status=%d body=%s", field, w.Code, w.Body.String())
			}
			body := w.Body.String()
			if !strings.Contains(body, `"finish_reason":"length"`) {
				t.Fatalf("%s: expected finish_reason=length in default Agent Bridge stream, got:\n%s", field, body)
			}
			if strings.Contains(body, `"finish_reason":"stop"`) {
				t.Fatalf("%s: must not report finish_reason=stop when truncated:\n%s", field, body)
			}
			if !strings.Contains(body, "data: [DONE]") {
				t.Fatalf("%s: expected [DONE] terminator:\n%s", field, body)
			}
			// 校验 usage.completion_tokens <= 10 且 > 0
			var gotCompTok int
			for _, line := range strings.Split(body, "\n") {
				if !strings.HasPrefix(line, "data: {") {
					continue
				}
				var frame struct {
					Usage *struct {
						CompletionTokens int `json:"completion_tokens"`
					} `json:"usage"`
				}
				if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &frame) == nil && frame.Usage != nil {
					gotCompTok = frame.Usage.CompletionTokens
				}
			}
			if gotCompTok <= 0 || gotCompTok > 10 {
				t.Fatalf("%s: expected 0 < completion_tokens <= 10, got %d\nbody=%s", field, gotCompTok, body)
			}
		}
	})

	t.Run("premature_eof_without_reply_end_emits_error_not_stop", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			sse  string
		}{
			{
				name: "partial_text_then_eof",
				sse:  "event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-eof-1\",\"section_id\":\"s1\"}}\n\nevent: CHUNK_DELTA\ndata: {\"text\":\"半截输出\"}\n\n",
			},
			{
				name: "empty_ack_then_eof",
				sse:  "event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-eof-2\",\"section_id\":\"s1\"}}\n\n",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mux := http.NewServeMux()
				mux.HandleFunc("/alice/office/tool_local/msg/ack", func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"data":{"msgs":[]}}`))
				})
				mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(tc.sse))
					// 刻意不发 SSE_REPLY_END 直接关闭连接
				})
				upstream := httptest.NewServer(mux)
				defer upstream.Close()
				srv := newDefaultSrv(t, upstream.URL)

				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"你好"}]}`))
				req.Header.Set("Authorization", "Bearer tok-test")
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, req)

				body := w.Body.String()
				if !strings.Contains(body, `"code":"upstream_stream_error"`) {
					t.Fatalf("expected upstream_stream_error SSE frame on premature EOF, got:\n%s", body)
				}
				if strings.Contains(body, `"finish_reason":"stop"`) {
					t.Fatalf("must NOT emit finish_reason=stop on premature EOF:\n%s", body)
				}
				if strings.Contains(body, "(空响应)") {
					t.Fatalf("must NOT fabricate (空响应) on premature EOF:\n%s", body)
				}
				if strings.Contains(body, "data: [DONE]") {
					t.Fatalf("must NOT emit data: [DONE] on premature EOF:\n%s", body)
				}
			})
		}
	})

	t.Run("ide_tool_call_cancel_is_not_mistaken_for_premature_eof", func(t *testing.T) {
		var ackServed sync.Once
		mux := http.NewServeMux()
		mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = w.Write([]byte("event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-tool-eof\",\"section_id\":\"s1\"}}\n\n"))
			_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"先执行命令\"}\n\n"))
			if fl != nil {
				fl.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		})
		mux.HandleFunc("/alice/office/tool_local/msg/ack", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			served := false
			ackServed.Do(func() { served = true })
			if !served {
				_, _ = w.Write([]byte(`{"data":{"msgs":[]}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"msgs": []any{
						map[string]any{
							"body": map[string]any{
								"cmd_call": map[string]any{
									"id":    "call_bash_ok",
									"name":  "Bash",
									"input": `{"command":"echo hi"}`,
									"agent_meta": map[string]any{
										"msg_id":     "msg-bash-ok",
										"sandbox_id": "sb-ok",
									},
								},
							},
						},
					},
				},
			})
		})
		upstream := httptest.NewServer(mux)
		defer upstream.Close()
		srv := newDefaultSrv(t, upstream.URL)

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"messages":[{"role":"user","content":"跑个命令"}]}`))
		req.Header.Set("Authorization", "Bearer tok-test")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)

		body := w.Body.String()
		if strings.Contains(body, `"upstream_stream_error"`) {
			t.Fatalf("IDE tool call cancel must NOT emit upstream_stream_error:\n%s", body)
		}
		if !strings.Contains(body, `"name":"Bash"`) || !strings.Contains(body, `"finish_reason":"tool_calls"`) || !strings.Contains(body, "data: [DONE]") {
			t.Fatalf("expected valid tool_calls stream + [DONE], got:\n%s", body)
		}
	})

	t.Run("ide_tool_call_exceeding_max_tokens_returns_length", func(t *testing.T) {
		var ackServed sync.Once
		mux := http.NewServeMux()
		mux.HandleFunc("/chat/completion", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = w.Write([]byte("event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":\"conv-tool-cap\",\"section_id\":\"s1\"}}\n\n"))
			if fl != nil {
				fl.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
		})
		mux.HandleFunc("/alice/office/tool_local/msg/ack", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			served := false
			ackServed.Do(func() { served = true })
			if !served {
				_, _ = w.Write([]byte(`{"data":{"msgs":[]}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"msgs": []any{
						map[string]any{
							"body": map[string]any{
								"cmd_call": map[string]any{
									"id":    "call_bash_big",
									"name":  "Bash",
									"input": `{"command":"` + strings.Repeat("echo long_payload && ", 20) + `true"}`,
									"agent_meta": map[string]any{
										"msg_id":     "msg-bash-big",
										"sandbox_id": "sb-big",
									},
								},
							},
						},
					},
				},
			})
		})
		upstream := httptest.NewServer(mux)
		defer upstream.Close()
		srv := newDefaultSrv(t, upstream.URL)

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"minimax-m4","stream":true,"max_tokens":2,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"跑个命令"}]}`))
		req.Header.Set("Authorization", "Bearer tok-test")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)

		body := w.Body.String()
		if strings.Contains(body, `"tool_calls"`) {
			t.Fatalf("over-budget IDE tool_calls must NOT be emitted:\n%s", body)
		}
		if !strings.Contains(body, `"finish_reason":"length"`) || !strings.Contains(body, "data: [DONE]") {
			t.Fatalf("expected finish_reason=length + [DONE], got:\n%s", body)
		}
	})
}
