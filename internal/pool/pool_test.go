package pool

import (
	"testing"
	"time"
)

func TestPickLeastInFlight(t *testing.T) {
	p := New(Options{Deterministic: true})
	p.Add(Key{Name: "a1", Key: "a1"})
	p.Add(Key{Name: "a2", Key: "a2"})
	p.Add(Key{Name: "a3", Key: "a3"})

	h1 := p.Pick(nil, false)
	if h1 == nil || h1.Name() != "a1" {
		t.Fatalf("first pick = %v, want a1", h1)
	}
	p.Acquire(h1.Name())

	h2 := p.Pick(nil, false)
	if h2 == nil || h2.Name() != "a2" {
		t.Fatalf("second pick = %v, want a2", h2)
	}
	p.Acquire(h2.Name())

	h3 := p.Pick(nil, false)
	if h3 == nil || h3.Name() != "a3" {
		t.Fatalf("third pick = %v, want a3", h3)
	}

	p.Release("a1")
	p.Release("a2")
	for _, st := range p.Stats() {
		if st.InFlight != 0 {
			t.Fatalf("account %s in_flight = %d, want 0", st.Name, st.InFlight)
		}
	}
}

func TestEnableRevivesDisabled(t *testing.T) {
	p := New(Options{RateLimitCooldown: time.Minute})
	p.Add(Key{Name: "a1", Key: "a1"})
	p.NoteAuthFailure("a1", "401")
	if p.Healthy() != 0 {
		t.Fatalf("healthy = %d, want 0", p.Healthy())
	}
	if !p.Enable("a1") || p.Healthy() != 1 {
		t.Fatalf("Enable failed, healthy = %d", p.Healthy())
	}
	if p.Enable("missing") {
		t.Fatal("Enable(missing) should return false")
	}
}

func TestOverloadFallbackOnlyWhenLastAccount(t *testing.T) {
	p := New(Options{
		Deterministic:     true,
		OverloadCooldown:  30 * time.Second,
		RateLimitCooldown: time.Minute,
	})
	p.Add(Key{Name: "a1", Key: "a1", Priority: 8})
	p.Add(Key{Name: "a2", Key: "a2", Priority: 10})

	// 1. a1 遇 502 进入过载冷却，池中还有健康的 a2 时，优先切到 a2
	p.NoteOverload("a1")
	h := p.Pick(nil, false)
	if h == nil || h.Name() != "a2" {
		t.Fatalf("want healthy backup a2, got %v", h)
	}

	// 2. a1 额度耗尽进入长期冷却，a2 也偶发 502 进入短冷却：
	// 全池只剩 a2 是过载短冷却，应兜底放行 a2，绝不放行额度耗尽的 a1
	p.NoteQuotaExhausted("a1", 24*time.Hour, "额度用完")
	p.NoteOverload("a2")
	h2 := p.Pick(nil, false)
	if h2 == nil || h2.Name() != "a2" {
		t.Fatalf("want overload fallback to last account a2, got %v", h2)
	}

	// 3. 若本次请求已经试过 a2（tried["a2"]=true），不能重复选 a2，也不会选额度耗尽的 a1
	if h3 := p.Pick(map[string]bool{"a2": true}, false); h3 != nil {
		t.Fatalf("want nil when a2 already tried and a1 quota exhausted, got %v", h3)
	}

	// 4. 若 a2 也额度耗尽或停用，兜底绝不放行
	p.NoteQuotaExhausted("a2", 24*time.Hour, "额度用完")
	if h4 := p.Pick(nil, false); h4 != nil {
		t.Fatalf("want nil when all accounts quota exhausted, got %v", h4)
	}
}
