package controller

import (
	"testing"
	"time"

	"github.com/gerardrecinto/control-plane/internal/clock"
	"github.com/gerardrecinto/control-plane/internal/cloud"
	"github.com/gerardrecinto/control-plane/internal/queue"
	"github.com/gerardrecinto/control-plane/internal/store"
)

// Real workers, real clock, watch stream: the path a deployed controller takes.
func TestRunConvergesFromWatchEvents(t *testing.T) {
	s, c := store.New(50), cloud.NewFake()
	ctl := New(s, c, queue.New(clock.Real{}.Now), func() int64 { return 1 })
	stop := make(chan struct{})
	defer close(stop)
	ctl.Run(stop, 4, time.Hour)
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		if _, err := s.Create(store.Object{Tenant: "acme", Name: n, Spec: store.Spec{Regions: []string{"us-west"}, Replicas: 1, Size: "small"}}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ready := 0
		for _, o := range s.List("acme") {
			if o.Status.Phase == "Ready" {
				ready++
			}
		}
		if ready == 5 {
			if c.Count() != 5 {
				t.Fatalf("instances %d", c.Count())
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("did not converge")
}
