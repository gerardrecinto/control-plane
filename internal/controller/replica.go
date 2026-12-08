package controller

import (
	"time"

	"github.com/gerardrecinto/control-plane/internal/lease"
)

// Replica is one control-plane instance in one region. Every replica runs; only the lease holder reconciles.
type Replica struct {
	ID      string
	Elector *lease.Elector
	C       *Controller
	leader  bool
	token   int64
}

func NewReplica(id string, l *lease.Lease, c *Controller) *Replica {
	r := &Replica{ID: id, Elector: &lease.Elector{Lease: l, ID: id}, C: c}
	c.Fence = func() int64 { return r.token }
	return r
}

func (r *Replica) IsLeader() bool { return r.leader }

// Step is one turn of the replica loop. A replica that has lost the lease stops working; one that
// does not know yet is stopped by the fencing token at the cloud API.
func (r *Replica) Step(now time.Time) {
	leader, token := r.Elector.Tick(now)
	r.token = token
	if leader && !r.leader {
		r.C.Log("%s became leader, fence %d", r.ID, token)
		r.C.ResyncAll()
	}
	r.leader = leader
	for leader && r.C.Process() {
	}
}
