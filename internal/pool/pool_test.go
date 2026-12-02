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
