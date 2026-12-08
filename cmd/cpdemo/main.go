// cpdemo runs the control plane through its failure cases on a fake clock and prints what happened.
package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/gerardrecinto/control-plane/internal/clock"
	"github.com/gerardrecinto/control-plane/internal/cloud"
	"github.com/gerardrecinto/control-plane/internal/controller"
	"github.com/gerardrecinto/control-plane/internal/lease"
	"github.com/gerardrecinto/control-plane/internal/queue"
	"github.com/gerardrecinto/control-plane/internal/store"
)

func main() {
	clk := clock.NewFake()
	s, c := store.New(500), cloud.NewFake()
	l := lease.New(10 * time.Second)
	step := func(format string, a ...any) { fmt.Printf("\n== "+format+"\n", a...) }
	// Only the quiet tenant and leadership changes are printed, the noisy tenant has 60 databases.
	logf := func(id string) func(string, ...any) {
		return func(f string, a ...any) {
			msg := fmt.Sprintf(f, a...)
			if strings.HasPrefix(msg, "quiet/") || strings.Contains(msg, "leader") || strings.Contains(msg, "fenced") {
				fmt.Printf("   [%s] %s\n", id, msg)
			}
		}
	}
	mk := func(id string) *controller.Replica {
		ctl := controller.New(s, c, queue.New(clk.Now), nil)
		ctl.Log = logf(id)
		return controller.NewReplica(id, l, ctl)
	}
	west, east := mk("us-west"), mk("us-east")
	both := func() {
		west.Step(clk.Now())
		east.Step(clk.Now())
	}
	enqueueAll := func() {
		for _, o := range s.List("") {
			west.C.Queue.Add(o.Key())
			east.C.Queue.Add(o.Key())
		}
	}
	phase := func(t, n string) string {
		o, _ := s.Get(t, n)
		return fmt.Sprintf("%s/%s phase=%s region=%s cloud=%s", t, n, o.Status.Phase, o.Status.Region, o.Status.CloudID)
	}
	spec := func(regions ...string) store.Spec { return store.Spec{Regions: regions, Replicas: 3, Size: "small"} }

	step("two tenants, one noisy (60 databases) and one quiet (1), one leader")
	s.SetQuota("noisy", 100)
	for i := 0; i < 60; i++ {
		s.Create(store.Object{Tenant: "noisy", Name: fmt.Sprintf("db-%02d", i), Spec: spec("us-west", "us-east")})
	}
	s.Create(store.Object{Tenant: "quiet", Name: "orders", Spec: spec("us-west", "us-east")})
	enqueueAll()
	fmt.Print("   first 6 keys dequeued:")
	var first []string
	for i := 0; i < 6; i++ {
		k, _ := west.C.Queue.Get()
		first = append(first, k)
		fmt.Print(" ", k)
	}
	for _, k := range first {
		west.C.Queue.Done(k)
		west.C.Queue.Add(k)
	}
	fmt.Println()
	west.Step(clk.Now())
	fmt.Println("  ", phase("quiet", "orders"))
	fmt.Printf("   cloud instances: %d, west leader=%v east leader=%v\n", c.Count(), west.IsLeader(), east.IsLeader())

	step("someone deletes quiet/orders in the console")
	o, _ := s.Get("quiet", "orders")
	c.DeleteOutOfBand(o.Status.CloudID)
	enqueueAll()
	both()
	fmt.Println("  ", phase("quiet", "orders"))

	step("us-west goes down: databases fail over to us-east")
	c.SetRegionDown("us-west", true)
	enqueueAll()
	both()
	fmt.Println("  ", phase("quiet", "orders"))

	step("the us-west control plane replica stops; us-east takes the lease after the TTL")
	clk.Advance(5 * time.Second)
	east.Step(clk.Now())
	fmt.Printf("   at 5s east leader=%v\n", east.IsLeader())
	clk.Advance(6 * time.Second)
	east.Step(clk.Now())
	fmt.Printf("   at 11s east leader=%v\n", east.IsLeader())

	step("us-west recovers; the stale old instances are cleaned up, nothing flaps back")
	c.SetRegionDown("us-west", false)
	enqueueAll()
	east.Step(clk.Now())
	fmt.Println("  ", phase("quiet", "orders"))
	fmt.Printf("   cloud instances: %d (one per database)\n", c.Count())

	step("the old leader wakes up and tries to write with its old fencing token")
	q, _ := s.Get("quiet", "orders")
	q.Spec.Replicas = 5
	s.Update(q)
	err := west.C.Reconcile("quiet/orders")
	fmt.Printf("   reconcile error: %v\n", err)
}
