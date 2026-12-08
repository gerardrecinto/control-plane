package queue

import (
	"fmt"
	"testing"
	"time"

	"github.com/gerardrecinto/control-plane/internal/clock"
)

func TestDuplicateAddsCollapse(t *testing.T) {
	q := New(clock.NewFake().Now)
	q.Add("a/x")
	q.Add("a/x")
	if q.Len() != 1 {
		t.Fatalf("len %d", q.Len())
	}
}

func TestAddWhileProcessingRunsAgainAfterDone(t *testing.T) {
	q := New(clock.NewFake().Now)
	q.Add("a/x")
	k, _ := q.Get()
	q.Add(k) // change arrives mid-reconcile
	if _, ok := q.Get(); ok {
		t.Fatal("same key must not run on two workers at once")
	}
	q.Done(k)
	if k2, ok := q.Get(); !ok || k2 != "a/x" {
		t.Fatal("key should be requeued after Done")
	}
}

func TestNoisyTenantDoesNotStarveOthers(t *testing.T) {
	q := New(clock.NewFake().Now)
	for i := 0; i < 100; i++ {
		q.Add(fmt.Sprintf("noisy/db-%d", i))
	}
	q.Add("quiet1/db")
	q.Add("quiet2/db")
	seen := map[string]int{}
	for i := 0; i < 6; i++ {
		k, _ := q.Get()
		seen[tenantOf(k)] = i
		q.Done(k)
	}
	if _, ok := seen["quiet1"]; !ok {
		t.Fatalf("quiet1 starved: %v", seen)
	}
	if seen["quiet1"] > 3 || seen["quiet2"] > 3 {
		t.Fatalf("quiet tenants served too late: %v", seen)
	}
}

func TestBackoffDoublesAndCaps(t *testing.T) {
	clk := clock.NewFake()
	q := New(clk.Now)
	var prev time.Duration
	for i := 0; i < 30; i++ {
		before := q.Pending()
		q.AddRateLimited("a/x")
		_ = before
		d := q.delayed[len(q.delayed)-1].due.Sub(clk.Now())
		if i < 10 && i > 0 && d != prev*2 {
			t.Fatalf("attempt %d: %v after %v", i, d, prev)
		}
		prev = d
	}
	if prev != 5*time.Minute {
		t.Fatalf("cap %v", prev)
	}
	q.Forget("a/x")
	if q.NumRequeues("a/x") != 0 {
		t.Fatal("forget must reset the failure count")
	}
}

func TestDelayedItemAppearsOnlyWhenDue(t *testing.T) {
	clk := clock.NewFake()
	q := New(clk.Now)
	q.AddAfter("a/x", time.Minute)
	if _, ok := q.Get(); ok {
		t.Fatal("not due yet")
	}
	clk.Advance(time.Minute)
	if k, ok := q.Get(); !ok || k != "a/x" {
		t.Fatal("should be due")
	}
}
