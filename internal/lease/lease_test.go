package lease

import (
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestOnlyOneHolderUntilExpiry(t *testing.T) {
	l := New(10 * time.Second)
	tokA, ok := l.Acquire("a", t0)
	if !ok || tokA != 1 {
		t.Fatal("a should win")
	}
	if _, ok := l.Acquire("b", t0.Add(9*time.Second)); ok {
		t.Fatal("b must wait for expiry")
	}
	tokB, ok := l.Acquire("b", t0.Add(11*time.Second))
	if !ok || tokB != 2 {
		t.Fatalf("b should take over with a higher token, got %d %v", tokB, ok)
	}
}

func TestOldLeaderCannotRenewAfterTakeover(t *testing.T) {
	l := New(10 * time.Second)
	tokA, _ := l.Acquire("a", t0)
	l.Acquire("b", t0.Add(11*time.Second))
	if l.Renew("a", tokA, t0.Add(12*time.Second)) {
		t.Fatal("a lost the lease")
	}
}

func TestLeaderCanRenewJustAfterExpiryIfNobodyElseTookIt(t *testing.T) {
	l := New(10 * time.Second)
	tok, _ := l.Acquire("a", t0)
	if !l.Renew("a", tok, t0.Add(11*time.Second)) {
		t.Fatal("renew should work while no one else holds it")
	}
}

func TestElectorTick(t *testing.T) {
	l := New(10 * time.Second)
	a := &Elector{Lease: l, ID: "a"}
	b := &Elector{Lease: l, ID: "b"}
	if ok, _ := a.Tick(t0); !ok {
		t.Fatal("a leads")
	}
	if ok, _ := b.Tick(t0); ok {
		t.Fatal("b follows")
	}
	if ok, _ := a.Tick(t0.Add(5 * time.Second)); !ok {
		t.Fatal("a renews")
	}
	if ok, tok := b.Tick(t0.Add(20 * time.Second)); !ok || tok != 2 {
		t.Fatal("b takes over after a stops ticking")
	}
	if ok, _ := a.Tick(t0.Add(21 * time.Second)); ok {
		t.Fatal("a must notice it lost")
	}
}
