package controller

import (
	"errors"
	"testing"
	"time"

	"github.com/gerardrecinto/control-plane/internal/clock"
	"github.com/gerardrecinto/control-plane/internal/cloud"
	"github.com/gerardrecinto/control-plane/internal/lease"
	"github.com/gerardrecinto/control-plane/internal/queue"
	"github.com/gerardrecinto/control-plane/internal/store"
)

type env struct {
	clk *clock.Fake
	s   *store.Store
	c   *cloud.Fake
	q   *queue.Queue
	ctl *Controller
}

func newEnv() *env {
	clk := clock.NewFake()
	s, c := store.New(50), cloud.NewFake()
	q := queue.New(clk.Now)
	return &env{clk, s, c, q, New(s, c, q, func() int64 { return 1 })}
}

func (e *env) create(tenant, name string, regions ...string) store.Object {
	o, err := e.s.Create(store.Object{Tenant: tenant, Name: name, Spec: store.Spec{Regions: regions, Replicas: 3, Size: "small"}})
	if err != nil {
		panic(err)
	}
	e.q.Add(o.Key())
	return o
}

// settle runs the controller, moving the fake clock forward past backoffs, until the queue is empty.
func (e *env) settle() {
	for i := 0; i < 500 && (e.ctl.Process() || e.q.Pending() > 0); i++ {
		if e.q.Len() == 0 {
			e.clk.Advance(time.Minute)
		}
	}
}

func (e *env) get(tenant, name string) store.Object {
	o, err := e.s.Get(tenant, name)
	if err != nil {
		panic(err)
	}
	return o
}

func TestProvisionsToReady(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west", "us-east")
	e.settle()
	o := e.get("acme", "orders")
	if o.Status.Phase != "Ready" || o.Status.Region != "us-west" || o.Status.ObservedGeneration != o.Generation {
		t.Fatalf("%+v", o.Status)
	}
	if e.c.Count() != 1 || !hasFinalizer(o) {
		t.Fatal("one instance and a finalizer expected")
	}
}

func TestSpecChangeUpdatesInPlaceWithoutRecreate(t *testing.T) {
	e := newEnv()
	o := e.create("acme", "orders", "us-west")
	e.settle()
	o = e.get("acme", "orders")
	o.Spec.Replicas, o.Spec.Size = 5, "large"
	if _, err := e.s.Update(o); err != nil {
		t.Fatal(err)
	}
	e.q.Add(o.Key())
	e.settle()
	got := e.get("acme", "orders")
	inst, _ := e.c.Get(got.Status.CloudID)
	if inst.Replicas != 5 || inst.Size != "large" || e.c.Creates != 1 || got.Status.ObservedGeneration != 2 {
		t.Fatalf("inst %+v creates %d obsgen %d", inst, e.c.Creates, got.Status.ObservedGeneration)
	}
}

func TestSettledObjectIsNotRewritten(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west")
	e.settle()
	before := e.get("acme", "orders").ResourceVersion
	for i := 0; i < 5; i++ {
		e.q.Add("acme/orders")
		e.settle()
	}
	if e.get("acme", "orders").ResourceVersion != before {
		t.Fatal("reconciling a converged object must not write")
	}
}

func TestRecreatesInstanceDeletedOutOfBand(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west")
	e.settle()
	old := e.get("acme", "orders").Status.CloudID
	e.c.DeleteOutOfBand(old)
	e.q.Add("acme/orders") // the periodic resync would do this
	e.settle()
	o := e.get("acme", "orders")
	if o.Status.CloudID == "" || o.Status.CloudID == old || o.Status.Phase != "Ready" || e.c.Count() != 1 {
		t.Fatalf("%+v", o.Status)
	}
}

func TestLostCreateResponseDoesNotLeakAnInstance(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west")
	e.c.LoseNextCreate()
	e.settle()
	if e.c.Count() != 1 || e.c.Creates != 1 {
		t.Fatalf("instances %d creates %d, the retry must reuse the client token", e.c.Count(), e.c.Creates)
	}
	if e.get("acme", "orders").Status.Phase != "Ready" {
		t.Fatal("should converge after the retry")
	}
}

func TestTransientFailuresRetryWithBackoff(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west")
	e.c.FailNext(3)
	for i := 0; i < 3; i++ {
		e.ctl.Process()
		e.clk.Advance(time.Hour)
	}
	if n := e.q.NumRequeues("acme/orders"); n != 3 {
		t.Fatalf("requeues %d", n)
	}
	e.settle()
	if e.get("acme", "orders").Status.Phase != "Ready" || e.q.NumRequeues("acme/orders") != 0 {
		t.Fatal("should recover and reset backoff")
	}
}

func TestInvalidSpecFailsOnceAndIsNotRetried(t *testing.T) {
	e := newEnv()
	o, _ := e.s.Create(store.Object{Tenant: "acme", Name: "bad", Spec: store.Spec{Regions: []string{"us-west"}, Replicas: 9, Size: "small"}})
	e.q.Add(o.Key())
	e.settle()
	got := e.get("acme", "bad")
	if got.Status.Phase != "Failed" || e.c.Count() != 0 || e.q.Pending() != 0 {
		t.Fatalf("%+v pending %d", got.Status, e.q.Pending())
	}
}

func TestDeleteRemovesInstanceThenRecord(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west")
	e.settle()
	e.s.Delete("acme", "orders")
	e.q.Add("acme/orders")
	e.settle()
	if _, err := e.s.Get("acme", "orders"); !errors.Is(err, store.ErrNotFound) || e.c.Count() != 0 {
		t.Fatal("record and instance should both be gone")
	}
}

func TestDeleteBlocksWhileCloudIsUnreachableThenCompletes(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west")
	e.settle()
	e.c.SetRegionDown("us-west", true)
	e.s.Delete("acme", "orders")
	e.q.Add("acme/orders")
	for i := 0; i < 5; i++ {
		e.ctl.Process()
		e.clk.Advance(time.Hour)
	}
	if o, err := e.s.Get("acme", "orders"); err != nil || !o.Deleting {
		t.Fatal("record must survive so the instance is not orphaned")
	}
	e.c.SetRegionDown("us-west", false)
	e.settle()
	if _, err := e.s.Get("acme", "orders"); !errors.Is(err, store.ErrNotFound) || e.c.Count() != 0 {
		t.Fatal("should finish once the region is back")
	}
}

func TestRegionFailoverMovesAndCleansUpOldInstanceLater(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west", "us-east")
	e.settle()
	old := e.get("acme", "orders").Status
	e.c.SetRegionDown("us-west", true)
	e.q.Add("acme/orders")
	e.settle()
	o := e.get("acme", "orders")
	if o.Status.Region != "us-east" || o.Status.Phase != "Ready" || o.Status.CloudID == old.CloudID {
		t.Fatalf("%+v", o.Status)
	}
	if len(o.Status.PendingDeletes) != 1 {
		t.Fatalf("old instance should wait for its region: %+v", o.Status.PendingDeletes)
	}
	e.c.SetRegionDown("us-west", false)
	e.q.Add("acme/orders")
	e.settle()
	o = e.get("acme", "orders")
	if len(o.Status.PendingDeletes) != 0 || e.c.Count() != 1 || o.Status.Region != "us-east" {
		t.Fatalf("pending %v instances %d region %s: must clean up and not flap back", o.Status.PendingDeletes, e.c.Count(), o.Status.Region)
	}
}

func TestNoHealthyRegionIsDegradedNotFailed(t *testing.T) {
	e := newEnv()
	e.create("acme", "orders", "us-west")
	e.settle()
	e.c.SetRegionDown("us-west", true)
	e.q.Add("acme/orders")
	for i := 0; i < 3; i++ {
		e.ctl.Process()
		e.clk.Advance(time.Hour)
	}
	if e.get("acme", "orders").Status.Phase != "Degraded" {
		t.Fatal("expected Degraded")
	}
	e.c.SetRegionDown("us-west", false)
	e.settle()
	if e.get("acme", "orders").Status.Phase != "Ready" {
		t.Fatal("expected recovery")
	}
}

func TestRestartedControllerConvergesFromStoreAlone(t *testing.T) {
	e := newEnv()
	for _, n := range []string{"a", "b", "c"} {
		e.create("acme", n, "us-west")
	}
	e.ctl.Process() // crash after one item: queue state is lost
	e2 := &env{e.clk, e.s, e.c, queue.New(e.clk.Now), nil}
	e2.ctl = New(e.s, e.c, e2.q, func() int64 { return 1 })
	e2.ctl.ResyncAll()
	e2.settle()
	for _, n := range []string{"a", "b", "c"} {
		if e.get("acme", n).Status.Phase != "Ready" {
			t.Fatalf("%s not ready", n)
		}
	}
	if e.c.Count() != 3 || e.c.Creates != 3 {
		t.Fatalf("instances %d creates %d", e.c.Count(), e.c.Creates)
	}
}

func TestQuietTenantIsReconciledBeforeNoisyBacklogDrains(t *testing.T) {
	e := newEnv()
	e.s.SetQuota("noisy", 200)
	for i := 0; i < 100; i++ {
		e.create("noisy", "db"+string(rune('a'+i%26))+string(rune('a'+i/26)), "us-west")
	}
	e.create("quiet", "db", "us-west")
	for i := 0; i < 4; i++ {
		e.ctl.Process()
	}
	if e.get("quiet", "db").Status.Phase != "Ready" {
		t.Fatal("quiet tenant waited behind the noisy backlog")
	}
}

func TestLeaderFailoverAndFencing(t *testing.T) {
	clk := clock.NewFake()
	s, c := store.New(50), cloud.NewFake()
	l := lease.New(10 * time.Second)
	mk := func(id string) *Replica { return NewReplica(id, l, New(s, c, queue.New(clk.Now), nil)) }
	a, b := mk("west"), mk("east")

	s.Create(store.Object{Tenant: "acme", Name: "orders", Spec: store.Spec{Regions: []string{"us-west"}, Replicas: 3, Size: "small"}})
	a.C.Queue.Add("acme/orders")
	a.Step(clk.Now())
	b.Step(clk.Now())
	if !a.IsLeader() || b.IsLeader() {
		t.Fatal("first replica leads")
	}
	if o, _ := s.Get("acme", "orders"); o.Status.Phase != "Ready" {
		t.Fatal("leader should reconcile")
	}

	// the leader hangs (GC pause, partition). Work arrives. The standby waits out the TTL, then takes over.
	o, _ := s.Get("acme", "orders")
	o.Spec.Replicas = 5
	s.Update(o)
	clk.Advance(5 * time.Second)
	b.Step(clk.Now())
	if b.IsLeader() {
		t.Fatal("standby must wait for the lease to expire")
	}
	clk.Advance(6 * time.Second)
	b.Step(clk.Now())
	if !b.IsLeader() {
		t.Fatal("standby should lead after expiry")
	}
	got, _ := s.Get("acme", "orders")
	inst, _ := c.Get(got.Status.CloudID)
	if inst.Replicas != 5 || got.Status.ObservedGeneration != 2 {
		t.Fatalf("new leader must pick up pending work from the store: %+v", inst)
	}

	// the old leader wakes up still believing it leads and tries to write. The cloud refuses.
	o, _ = s.Get("acme", "orders")
	o.Spec.Replicas = 1
	s.Update(o)
	err := a.C.Reconcile("acme/orders")
	if !errors.Is(err, cloud.ErrStaleToken) {
		t.Fatalf("want stale token, got %v", err)
	}
	inst, _ = c.Get(got.Status.CloudID)
	if inst.Replicas != 5 {
		t.Fatal("zombie leader changed the cloud")
	}
	a.Step(clk.Now())
	if a.IsLeader() {
		t.Fatal("old leader must notice it lost the lease")
	}
}
