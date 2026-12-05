package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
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
