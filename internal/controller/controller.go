// Package controller reconciles Database objects toward the cloud. Reconcile is level-triggered and
// idempotent: it looks at desired state and observed state and does the next step, never "what changed".
package controller

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/gerardrecinto/control-plane/internal/cloud"
	"github.com/gerardrecinto/control-plane/internal/queue"
	"github.com/gerardrecinto/control-plane/internal/store"
)

const Finalizer = "cloud.cleanup"

var (
	ErrNoHealthyRegion = errors.New("no healthy region in spec.regions")
	ErrInvalid         = errors.New("invalid spec")
)

type Controller struct {
	Store *store.Store
	Cloud cloud.Provider
	Queue *queue.Queue
	Fence func() int64 // current leader's fencing token
	Log   func(format string, args ...any)
}

func New(s *store.Store, c cloud.Provider, q *queue.Queue, fence func() int64) *Controller {
	return &Controller{Store: s, Cloud: c, Queue: q, Fence: fence, Log: func(string, ...any) {}}
}

// ResyncAll enqueues every object. Run it on a timer and whenever leadership is gained: it is what
// makes dropped watch events and a restarted process harmless.
func (c *Controller) ResyncAll() {
	for _, o := range c.Store.List("") {
		c.Queue.Add(o.Key())
	}
}

// Process handles one ready key. It returns false when the queue has nothing due.
func (c *Controller) Process() bool {
	key, ok := c.Queue.Get()
	if !ok {
		return false
	}
	defer c.Queue.Done(key)
	switch err := c.Reconcile(key); {
	case err == nil:
		c.Queue.Forget(key)
	case errors.Is(err, cloud.ErrStaleToken):
		c.Log("%s: fenced off, a newer leader exists", key) // not our job any more; the new leader resyncs
	default:
		c.Log("%s: %v, retry #%d", key, err, c.Queue.NumRequeues(key)+1)
		c.Queue.AddRateLimited(key)
	}
	return true
}

func validate(sp store.Spec) error {
	switch {
	case len(sp.Regions) == 0:
		return fmt.Errorf("%w: regions is empty", ErrInvalid)
	case sp.Replicas < 1 || sp.Replicas > 7:
		return fmt.Errorf("%w: replicas must be 1 to 7", ErrInvalid)
	case sp.Size != "small" && sp.Size != "medium" && sp.Size != "large":
		return fmt.Errorf("%w: size must be small, medium or large", ErrInvalid)
	}
	return nil
}

func (c *Controller) Reconcile(key string) error {
	i := strings.IndexByte(key, '/')
	o, err := c.Store.Get(key[:i], key[i+1:])
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if o.Deleting {
		return c.finalize(o)
	}
	if err := validate(o.Spec); err != nil {
		st := o.Status
		st.Phase, st.ObservedGeneration = "Failed", o.Generation
		st.Conditions = setCond(st.Conditions, "Ready", "InvalidSpec", err.Error())
		_, uerr := c.save(o, st)
		return uerr // invalid input is not retried until the spec changes
	}
	if !hasFinalizer(o) {
		o.Finalizers = append(o.Finalizers, Finalizer)
		if o, err = c.Store.Update(o); err != nil {
			return err
		}
	}
	return c.converge(o)
}

func (c *Controller) converge(o store.Object) error {
	st := o.Status
	st.PendingDeletes = c.sweep(st.PendingDeletes)

	if st.CloudID != "" {
		_, err := c.Cloud.Get(st.CloudID)
		switch {
		case err == nil:
		case errors.Is(err, cloud.ErrNotFound):
			st.Conditions = setCond(st.Conditions, "Drifted", "DeletedOutOfBand", "instance "+st.CloudID+" was removed outside the controller")
			c.Log("%s: %s vanished, recreating", o.Key(), st.CloudID)
			st.CloudID, st.Region = "", ""
			st.Epoch++
			var serr error
			if o, serr = c.save(o, st); serr != nil {
				return serr
			}
		case errors.Is(err, cloud.ErrRegionDown):
			// handled by placement below
		default:
			return err
		}
	}

	target := place(o.Spec.Regions, st.Region, c.Cloud)
	if target == "" {
		st.Phase = "Degraded"
		st.Conditions = setCond(st.Conditions, "Ready", "NoHealthyRegion", ErrNoHealthyRegion.Error())
		if _, err := c.save(o, st); err != nil {
			return err
		}
		return ErrNoHealthyRegion
	}
	if st.CloudID != "" && target != st.Region {
		c.Log("%s: failing over %s to %s", o.Key(), st.Region, target)
		st.PendingDeletes = append(st.PendingDeletes, store.Pending{Region: st.Region, ID: st.CloudID})
		st.Conditions = setCond(st.Conditions, "FailedOver", "RegionChange", st.Region+" to "+target)
		st.CloudID, st.Region = "", ""
		st.Epoch++
		var serr error
		if o, serr = c.save(o, st); serr != nil {
			return serr
		}
	}

	if st.CloudID == "" {
		token := fmt.Sprintf("%s#%d", o.Key(), st.Epoch)
		inst, err := c.Cloud.Create(c.Fence(), token, target, o.Spec.Size, o.Spec.Replicas)
		if err != nil {
			return err
		}
		st.CloudID, st.Region = inst.ID, inst.Region
		var serr error
		if o, serr = c.save(o, st); serr != nil { // a crash before this write is safe: the retry reuses the token
			return serr
		}
	} else if inst, err := c.Cloud.Get(st.CloudID); err != nil {
		return err
	} else if inst.Size != o.Spec.Size || inst.Replicas != o.Spec.Replicas {
		if err := c.Cloud.Update(c.Fence(), st.CloudID, o.Spec.Size, o.Spec.Replicas); err != nil {
			return err
		}
	}

	st.Phase, st.ObservedGeneration = "Ready", o.Generation
	st.Conditions = setCond(st.Conditions, "Ready", "Provisioned", "running in "+st.Region)
	_, err := c.save(o, st)
	return err
}

func (c *Controller) finalize(o store.Object) error {
	st := o.Status
	st.PendingDeletes = c.sweep(st.PendingDeletes)
	if st.CloudID != "" {
		err := c.Cloud.Delete(c.Fence(), st.CloudID)
		if err != nil && !errors.Is(err, cloud.ErrNotFound) {
			return err // keep the finalizer: deleting the record before the instance would leak the instance
		}
		st.CloudID = ""
	}
	if len(st.PendingDeletes) > 0 {
		if _, err := c.save(o, st); err != nil {
			return err
		}
		return fmt.Errorf("%d instances still waiting for their region", len(st.PendingDeletes))
	}
	o.Finalizers = without(o.Finalizers, Finalizer)
	_, err := c.Store.Update(o)
	return err
}

func (c *Controller) sweep(p []store.Pending) []store.Pending {
	var left []store.Pending
	for _, x := range p {
		if err := c.Cloud.Delete(c.Fence(), x.ID); err != nil && !errors.Is(err, cloud.ErrNotFound) {
			left = append(left, x)
		}
	}
	return left
}

// place keeps the current region while it is healthy and still listed, otherwise takes the first
// healthy region in spec order. Sticky on purpose: moving a healthy database is an outage we caused.
func place(regions []string, current string, p cloud.Provider) string {
	for _, r := range regions {
		if r == current && p.RegionUp(r) {
			return r
		}
	}
	for _, r := range regions {
		if p.RegionUp(r) {
			return r
		}
	}
	return ""
}

// save writes status only when it changed, so a settled object produces no watch events.
func (c *Controller) save(o store.Object, st store.Status) (store.Object, error) {
	if reflect.DeepEqual(o.Status, st) {
		return o, nil
	}
	o.Status = st
	return c.Store.UpdateStatus(o)
}

func setCond(cs []store.Condition, typ, reason, msg string) []store.Condition {
	for i := range cs {
		if cs[i].Type == typ {
			cs[i] = store.Condition{Type: typ, Reason: reason, Message: msg}
			return cs
		}
	}
	return append(cs, store.Condition{Type: typ, Reason: reason, Message: msg})
}

func hasFinalizer(o store.Object) bool {
	for _, f := range o.Finalizers {
		if f == Finalizer {
			return true
		}
	}
	return false
}

func without(fs []string, f string) []string {
	var out []string
	for _, x := range fs {
		if x != f {
			out = append(out, x)
		}
	}
	return out
}

// Run drives the controller from the watch stream with real workers. Tests and the demo call
// Process directly so time is deterministic.
func (c *Controller) Run(stop <-chan struct{}, workers int, resync time.Duration) {
	events := c.Store.Watch()
	c.ResyncAll()
	go func() {
		t := time.NewTicker(resync)
		defer t.Stop()
		for {
			select {
			case ev := <-events:
				c.Queue.Add(ev.Obj.Key())
			case <-t.C:
				c.ResyncAll()
			case <-stop:
				return
			}
		}
	}()
	for i := 0; i < workers; i++ {
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if !c.Process() {
					time.Sleep(10 * time.Millisecond)
				}
			}
		}()
	}
}
