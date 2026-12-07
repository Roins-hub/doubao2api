package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"doubao2api/internal/config"
)

func TestConcurrentAdminReloadModelsNoRace(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: CHUNK_DELTA\ndata: {\"text\":\"ok\"}\n\nevent: SSE_REPLY_END\ndata: {\"end_type\":1,\"msg_finish_attr\":{\"brief\":\"ok\"}}\n\n"))
	}))
	defer upstream.Close()

	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "config.json")
	t.Setenv("DOUBAO2API_CONFIG", cfgPath)
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))
	t.Setenv("DOUBAO2API_POOL_STATE", filepath.Join(tmp, "pool_state.json"))
	t.Setenv("DOUBAO2API_ADMIN_TOKEN", "tok-test")

	writeCfg := func(ver int) {
		models := []string{"model-a", "model-b"}
		aliases := map[string]string{"model-a": "key-a-v1", "model-b": "key-b-v1"}
		if ver%2 == 1 {
			models = []string{"model-a", "model-c"}
			aliases = map[string]string{"model-a": "key-a-v2", "model-c": "key-c-v2"}
		}
		raw, _ := json.Marshal(map[string]any{
			"api_keys":      []string{"tok-test"},
			"default_model": "model-a",
			"models":        models,
			"model_aliases": aliases,
			"model_params": map[string]any{
				"model-a": map[string]any{"total_window_size": "256000", "reasoning_levels": []string{"低", "高"}, "default_effort": "高"},
			},
			"upstream": map[string]any{"chat_url": upstream.URL, "timeout_seconds": 10, "heartbeat_seconds": 30},
		})
		tmpPath := cfgPath + ".tmp"
		if err := os.WriteFile(tmpPath, raw, 0644); err == nil {
			_ = os.Rename(tmpPath, cfgPath)
		}
	}
	writeCfg(0)

	f := false
	cfg := &config.Config{
		APIKeys:      []string{"tok-test"},
		DefaultModel: "model-a",
		Models:       []string{"model-a", "model-b"},
		ModelAliases: map[string]string{"model-a": "key-a-v1", "model-b": "key-b-v1"},
		Accounts:     []config.Account{{Name: "acc-1", Cookie: "sessionid=test", DeviceID: "12345"}},
	}
	cfg.WorkMode.Enabled = true
	cfg.AgentBridge.Enabled = &f
	cfg.Upstream.ChatURL = upstream.URL
	cfg.Upstream.TimeoutSeconds = 10
	cfg.Upstream.HeartbeatSeconds = 30
	srv := New(cfg)

	var wg sync.WaitGroup
	// 并发写入热重载
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			writeCfg(i)
			req := httptest.NewRequest(http.MethodPost, "/admin/reload-models", nil)
			req.RemoteAddr = "127.0.0.1:12345"
			req.Header.Set("Authorization", "Bearer tok-test")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Errorf("reload-models #%d status=%d body=%s", i, w.Code, w.Body.String())
			}
		}
	}()

	// 并发读取模型清单与发起对话请求
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				req1 := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
				req1.Header.Set("Authorization", "Bearer tok-test")
				w1 := httptest.NewRecorder()
				srv.ServeHTTP(w1, req1)
				if w1.Code != http.StatusOK {
					t.Errorf("/v1/models status=%d", w1.Code)
				}

				req2 := httptest.NewRequest(http.MethodGet, "/admin/models", nil)
				req2.RemoteAddr = "127.0.0.1:12345"
				req2.Header.Set("Authorization", "Bearer tok-test")
				w2 := httptest.NewRecorder()
				srv.ServeHTTP(w2, req2)
				if w2.Code != http.StatusOK {
					t.Errorf("/admin/models status=%d", w2.Code)
				}

				chatBody := `{"model":"model-a","stream":false,"messages":[{"role":"user","content":"hi"}]}`
				req3 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(chatBody))
				req3.Header.Set("Authorization", "Bearer tok-test")
				w3 := httptest.NewRecorder()
				srv.ServeHTTP(w3, req3)
				if w3.Code != http.StatusOK {
					t.Errorf("/v1/chat/completions status=%d body=%s", w3.Code, w3.Body.String())
				}
			}
		}()
	}
	wg.Wait()
}
