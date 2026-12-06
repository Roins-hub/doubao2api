package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"doubao2api/internal/config"
)

func TestRequestLogsRecordPersistAndAdminAPI(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	t.Setenv("DOUBAO2API_ADMIN_TOKEN", "tok-test")

	reqLogMu.Lock()
	reqLogsBuf = nil
	reqLogMu.Unlock()

	cfg := &config.Config{
		APIKeys: []string{"tok-test"},
	}
	cfg.Upstream.TimeoutSeconds = 30
	srv := New(cfg)

	srv.recordRequestLog(RequestLog{
		Model:     "deepseek-v4-flash",
		Account:   "acc-1",
		Status:    200,
		LatencyMs: 880,
		Chars:     42,
		Conv:      "panel-test",
		Endpoint:  "/v1/chat/completions",
	})
	srv.recordRequestLog(RequestLog{
		Model:     "kimi-k3.1-pro",
		Account:   "acc-2",
		Status:    503,
		LatencyMs: 1200,
		Conv:      "responses",
		Endpoint:  "/v1/responses",
		Error:     "upstream busy",
	})

	req := httptest.NewRequest(http.MethodGet, "/admin/logs?limit=10", nil)
	req.RemoteAddr = "127.0.0.1:12345"
	req.Header.Set("Authorization", "Bearer tok-test")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp struct {
		Logs []RequestLog `json:"logs"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(resp.Logs) != 2 {
		t.Fatalf("expected 2 logs, got %d", len(resp.Logs))
	}
	if resp.Logs[0].Account != "acc-2" || resp.Logs[1].Account != "acc-1" {
		t.Fatalf("unexpected order/accounts: %+v", resp.Logs)
	}

	reqLogMu.Lock()
	reqLogsBuf = nil
	reqLogMu.Unlock()
	srv.loadRequestLogs()

	reqLogMu.RLock()
	gotLen := len(reqLogsBuf)
	reqLogMu.RUnlock()
	if gotLen != 2 {
		t.Fatalf("expected 2 reloaded logs, got %d", gotLen)
	}
}

func TestFormatConvLabelExtractsShortSessionID(t *testing.T) {
	ccJSON := `u:{"device_id":"935ed6363398b3b36511583334930d5808d745eeca9a9d1311b3b09819ab4025","account_uuid":"","session_id":"1c1be658-7352-42e0-b2d7-1c872676c29d"}`
	if got := formatConvLabel(ccJSON, "/v1/messages"); got != "messages · 1c1be658" {
		t.Fatalf("claude code json label = %q, want %q", got, "messages · 1c1be658")
	}

	ccLegacy := `u:user_abc123_account__session_9f8e7d6c-1111-2222-3333-444455556666`
	if got := formatConvLabel(ccLegacy, "/v1/messages"); got != "messages · 9f8e7d6c" {
		t.Fatalf("claude code legacy label = %q, want %q", got, "messages · 9f8e7d6c")
	}

	if got := formatConvLabel("h:123456", "/v1/responses"); got != "responses" {
		t.Fatalf("responses fallback = %q, want responses", got)
	}

	if got := formatConvLabel("c:panel-test", "/v1/chat/completions"); got != "panel-test" {
		t.Fatalf("short custom conv = %q, want panel-test", got)
	}
}
