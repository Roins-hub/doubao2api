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
