package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPrioritySchedulingAndSingleAccountTest(t *testing.T) {
	f := newFakeDoubao(t)
	s, _ := newAuditTestServer(t, f.srv.URL, func(cfg map[string]any) {
		cfg["accounts"] = []map[string]any{
			{"name": "low-prio", "cookie": "sessionid=low", "priority": 50},
			{"name": "high-prio", "cookie": "sessionid=high", "priority": 1},
		}
	})

	// 1. High-priority account (priority=1) must be picked over low-prio (priority=50)
	for i := 0; i < 5; i++ {
		h := s.pool.Pick(nil, false)
		if h == nil || h.Name() != "high-prio" {
			t.Fatalf("expected high-prio, got %v", h)
		}
	}

	// 2. When high-prio is cooling, automatically fail over to low-prio
	s.pool.NoteRateLimit("high-prio", time.Minute)
	h := s.pool.Pick(nil, false)
	if h == nil || h.Name() != "low-prio" {
		t.Fatalf("expected failover to low-prio, got %v", h)
	}
	s.pool.Enable("high-prio")

	// 3. Hot-update priority via SetPriority: flip low-prio -> 1, high-prio -> 20
	s.pool.SetPriority("high-prio", 20)
	s.pool.SetPriority("low-prio", 1)
	h2 := s.pool.Pick(nil, false)
	if h2 == nil || h2.Name() != "low-prio" {
		t.Fatalf("expected low-prio after SetPriority(1), got %v", h2)
	}

	// 4. POST /admin/accounts/test pins strictly to requested account (even if not highest priority)
	treq := httptest.NewRequest(http.MethodPost, "/admin/accounts/test", strings.NewReader(`{"name":"high-prio","model":"deepseek"}`))
	treq.RemoteAddr = "127.0.0.1:12345"
	treq.Header.Set("Authorization", "Bearer sk-down")
	trec := httptest.NewRecorder()
	s.ServeHTTP(trec, treq)
	if trec.Code != http.StatusOK {
		t.Fatalf("adminTestAccount HTTP %d: %s", trec.Code, trec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(trec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["ok"] != true || out["account"] != "high-prio" || out["reply"] == "" {
		t.Fatalf("unexpected adminTestAccount result: %#v", out)
	}
}
