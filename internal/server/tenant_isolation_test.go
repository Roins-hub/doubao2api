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

	"doubao2api/internal/config"
)

func TestResponsesAndChatConversationIsolatedAcrossAPIKeys(t *testing.T) {
	type upCall struct {
		acct   string
		convID string
	}
	var mu sync.Mutex
	var calls []upCall
	var seq atomic.Int64

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body struct {
			ClientMeta struct {
				ConversationID string `json:"conversation_id"`
			} `json:"client_meta"`
		}
		_ = json.Unmarshal(raw, &body)
		acct := "a1"
		if strings.Contains(r.Header.Get("Cookie"), "sessionid=a2") {
			acct = "a2"
		}
		mu.Lock()
		calls = append(calls, upCall{acct: acct, convID: body.ClientMeta.ConversationID})
		mu.Unlock()

		ackConv := body.ClientMeta.ConversationID
		if ackConv == "" {
			ackConv = fmt.Sprintf("conv-%s-%d", acct, seq.Add(1))
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = fmt.Fprintf(w, "event: SSE_ACK\ndata: {\"ack_client_meta\":{\"conversation_id\":%q,\"section_id\":\"sec-1\"}}\n\n", ackConv)
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"ok\"}\n\n"))
		_, _ = w.Write([]byte("event: SSE_REPLY_END\ndata: {\"end_type\":1,\"msg_finish_attr\":{\"brief\":\"ok\"}}\n\n"))
	}))
	defer up.Close()

	tmp := t.TempDir()
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_POOL_STATE", filepath.Join(tmp, "pool_state.json"))

	cfgMap := map[string]any{
		"listen":        "127.0.0.1:0",
		"api_keys":      []string{"sk-tenant-a", "sk-tenant-b"},
		"accounts":      []map[string]any{{"name": "a1", "cookie": "sessionid=a1"}, {"name": "a2", "cookie": "sessionid=a2"}},
		"default_model": "doubao",
		"work_mode":     map[string]any{"enabled": true},
		"agent_bridge":  map[string]any{"enabled": false},
		"upstream": map[string]any{
			"chat_url":          up.URL + "/chat/completion",
			"heartbeat_seconds": 30,
			"timeout_seconds":   10,
		},
		"pool": map[string]any{"deterministic": true, "sticky_ttl": "5m"},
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

	send := func(path, apiKey, payload string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+apiKey)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("path=%s key=%s status=%d body=%s", path, apiKey, w.Code, w.Body.String())
		}
		return w
	}

	// 1. /v1/responses 使用相同 metadata.conversation_id：
	//    租户 A 连续两轮应复用同一上游会话与粘性账号；租户 B 使用同一 conversation_id 必须隔离（新建会话，不得复用 A 的 convID 或粘性账号）。
	respPayload := `{"model":"doubao","stream":false,"metadata":{"conversation_id":"shared-session"},"input":"你好"}`
	send("/v1/responses", "sk-tenant-a", respPayload)
	send("/v1/responses", "sk-tenant-a", respPayload)
	send("/v1/responses", "sk-tenant-b", respPayload)

	mu.Lock()
	if len(calls) != 3 {
		mu.Unlock()
		t.Fatalf("expected 3 upstream calls, got %d", len(calls))
	}
	c0, c1, c2 := calls[0], calls[1], calls[2]
	mu.Unlock()

	if c0.convID != "" {
		t.Fatalf("tenant A turn 1 expected empty convID, got %q", c0.convID)
	}
	if c1.convID == "" || c1.acct != c0.acct {
		t.Fatalf("tenant A turn 2 should reuse same convID and sticky account: turn1=%+v turn2=%+v", c0, c1)
	}
	if c2.convID != "" {
		t.Fatalf("tenant B MUST NOT reuse tenant A's upstream conversation_id, got %q", c2.convID)
	}
	// 验证粘性选号键本身也已按密钥隔离：租户 A 与租户 B 拥有各自独立的 sticky 绑定
	stA, okA := srv.pool.ResolveSticky("k:k1|c:shared-session")
	stB, okB := srv.pool.ResolveSticky("k:k2|c:shared-session")
	if !okA || !okB || stA == "" || stB == "" {
		t.Fatalf("expected independent sticky bindings for k1 and k2, got k1=(%q,%v) k2=(%q,%v)", stA, okA, stB, okB)
	}
	if _, shared := srv.pool.ResolveSticky("c:shared-session"); shared {
		t.Fatal("global unscoped sticky key c:shared-session must not be populated for authenticated keys")
	}

	// 2. /responses 无显式 conversation_id，仅靠首条消息哈希：两个密钥发相同 input 也必须完全隔离。
	anonPayload := `{"model":"doubao","stream":false,"input":"相同的首条消息"}`
	send("/responses", "sk-tenant-a", anonPayload)
	send("/responses", "sk-tenant-b", anonPayload)

	mu.Lock()
	c3, c4 := calls[3], calls[4]
	mu.Unlock()
	if c3.convID != "" || c4.convID != "" {
		t.Fatalf("different keys with identical first message must not share conversation_id: A=%+v B=%+v", c3, c4)
	}

	// 3. /v1/chat/completions 使用相同 user 字段：两个密钥同样必须隔离。
	chatPayload := `{"model":"doubao","stream":false,"user":"alice","messages":[{"role":"user","content":"hi"}]}`
	send("/v1/chat/completions", "sk-tenant-a", chatPayload)
	send("/v1/chat/completions", "sk-tenant-b", chatPayload)

	mu.Lock()
	c5, c6 := calls[5], calls[6]
	mu.Unlock()
	if c5.convID != "" || c6.convID != "" {
		t.Fatalf("different keys with same user must not share conversation_id: A=%+v B=%+v", c5, c6)
	}

	// 4. formatConvLabel 应剥离内部租户前缀，不暴露 k:<id>|
	if got := formatConvLabel("k:k1|c:shared-session", "/v1/responses"); got != "shared-session" {
		t.Fatalf("formatConvLabel c: got %q, want shared-session", got)
	}
	if got := formatConvLabel("k:k2|u:alice", "/v1/chat/completions"); got != "alice" {
		t.Fatalf("formatConvLabel u: got %q, want alice", got)
	}
	if got := formatConvLabel("k:k1|h:deadbeef1234", "/v1/responses"); got != "responses" {
		t.Fatalf("formatConvLabel h: got %q, want responses", got)
	}
}
