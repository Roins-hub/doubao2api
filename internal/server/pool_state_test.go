package server

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"doubao2api/internal/config"
)

func TestPoolStatePersistsAcrossServerRestarts(t *testing.T) {
	tmp := t.TempDir()
	stateFile := filepath.Join(tmp, "pool_state.json")
	t.Setenv("DOUBAO2API_POOL_STATE", stateFile)
	t.Setenv("DOUBAO2API_REQLOGS", filepath.Join(tmp, "request_logs.jsonl"))
	t.Setenv("DOUBAO2API_KEYS", filepath.Join(tmp, "keys.json"))
	t.Setenv("DOUBAO2API_USAGE", filepath.Join(tmp, "usage.jsonl"))
	t.Setenv("DOUBAO2API_ACCOUNTS", filepath.Join(tmp, "accounts.json"))

	mkCfg := func() *config.Config {
		cfg := &config.Config{
			APIKeys:      []string{"tok-test"},
			DefaultModel: "minimax-m4",
			Models:       []string{"minimax-m4"},
			Accounts: []config.Account{
				{Name: "acc-1", Cookie: "c1", DeviceID: "1", Priority: 8},
				{Name: "acc-2", Cookie: "c2", DeviceID: "2", Priority: 8},
				{Name: "acc-3", Cookie: "c3", DeviceID: "3", Priority: 10},
			},
		}
		cfg.Upstream.TimeoutSeconds = 10
		return cfg
	}

	// 1. 实例 1：acc-1 额度耗尽冷却 7 天，acc-2 鉴权停用，acc-3 仅偶发 5xx 过载冷却 15s
	s1 := New(mkCfg())
	s1.pool.NoteQuotaExhausted("acc-1", 72*time.Hour, "近 7 天免费额度已用完，预计12月12日 20:30 恢复。")
	s1.pool.NoteAuthFailure("acc-2", "HTTP 401")
	s1.pool.NoteOverload("acc-3")

	// 2. 实例 2（模拟重启）：acc-1 冷却与 acc-2 停用应自动恢复，acc-3 偶发过载不跨重启保留
	s2 := New(mkCfg())
	if got := s2.pool.Healthy(); got != 1 {
		t.Fatalf("after restart healthy=%d, want 1 (stats=%+v)", got, s2.pool.Stats())
	}
	stats := map[string]bool{}
	for _, st := range s2.pool.Stats() {
		switch st.Name {
		case "acc-1":
			if !st.Cooling || st.CoolLeftMS < int64(70*time.Hour/time.Millisecond) || !strings.Contains(st.Reason, "免费额度已用完") {
				t.Fatalf("acc-1 cooldown not restored properly: %+v", st)
			}
			stats["acc-1"] = true
		case "acc-2":
			if !st.Disabled || st.Reason != "HTTP 401" {
				t.Fatalf("acc-2 disabled state not restored: %+v", st)
			}
			stats["acc-2"] = true
		case "acc-3":
			if st.Cooling || st.Disabled {
				t.Fatalf("acc-3 transient overload should not persist across restart: %+v", st)
			}
			stats["acc-3"] = true
		}
	}
	if len(stats) != 3 {
		t.Fatalf("missing accounts in stats: %+v", stats)
	}

	// 3. 人工恢复 acc-1 后再次重启，acc-1 应保持可用
	s2.pool.Enable("acc-1")
	s3 := New(mkCfg())
	if got := s3.pool.Healthy(); got != 2 {
		t.Fatalf("after Enable+restart healthy=%d, want 2 (stats=%+v)", got, s3.pool.Stats())
	}
}
