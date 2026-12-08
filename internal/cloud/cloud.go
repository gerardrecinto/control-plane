// Package cloud is the provisioning API the controller drives, and an in-memory fake of it that can
// fail the ways real clouds do: transient errors, lost responses, regions going down, resources
// deleted behind your back, and stale writers.
package cloud

import (
	"errors"
	"fmt"
	"sync"
)

var (
	ErrNotFound   = errors.New("instance not found")
	ErrRegionDown = errors.New("region unavailable")
	ErrTransient  = errors.New("transient cloud error")
	ErrStaleToken = errors.New("stale fencing token")
)

type Instance struct {
	ID, Region, Size string
	Replicas         int
}

// Every mutating call carries the caller's fencing token. Create also carries a client token so a
// retry after a lost response returns the same instance instead of making a second one.
type Provider interface {
	Create(fence int64, clientToken, region, size string, replicas int) (Instance, error)
	Get(id string) (Instance, error)
	Update(fence int64, id, size string, replicas int) error
	Delete(fence int64, id string) error
	RegionUp(region string) bool
}

type Fake struct {
	mu        sync.Mutex
	next      int
	instances map[string]Instance
	byToken   map[string]string
	down      map[string]bool
	maxFence  int64

	failNext       int  // next N mutating calls fail with ErrTransient before doing anything
	loseNextCreate bool // next Create succeeds, then reports ErrTransient

	Creates, Updates, Deletes int // successful calls, for assertions
}

func NewFake() *Fake {
	return &Fake{instances: map[string]Instance{}, byToken: map[string]string{}, down: map[string]bool{}}
}

func (f *Fake) FailNext(n int)                 { f.mu.Lock(); f.failNext = n; f.mu.Unlock() }
func (f *Fake) LoseNextCreate()                { f.mu.Lock(); f.loseNextCreate = true; f.mu.Unlock() }
func (f *Fake) SetRegionDown(r string, d bool) { f.mu.Lock(); f.down[r] = d; f.mu.Unlock() }

// DeleteOutOfBand removes an instance without going through the controller: an operator, a console
// click, or a cloud-side failure.
func (f *Fake) DeleteOutOfBand(id string) {
	f.mu.Lock()
	f.remove(id)
	f.mu.Unlock()
}

func (f *Fake) Count() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.instances) }

func (f *Fake) RegionUp(r string) bool { f.mu.Lock(); defer f.mu.Unlock(); return !f.down[r] }

func (f *Fake) remove(id string) {
	delete(f.instances, id)
	for tok, i := range f.byToken {
		if i == id {
			delete(f.byToken, tok)
		}
	}
}

func (f *Fake) guard(fence int64) error {
	if fence < f.maxFence {
		return ErrStaleToken
	}
	f.maxFence = fence
	if f.failNext > 0 {
		f.failNext--
		return ErrTransient
	}
	return nil
}

func (f *Fake) Create(fence int64, clientToken, region, size string, replicas int) (Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.guard(fence); err != nil {
		return Instance{}, err
	}
	if f.down[region] {
		return Instance{}, ErrRegionDown
	}
	if id, ok := f.byToken[clientToken]; ok {
		return f.instances[id], nil
	}
	f.next++
	inst := Instance{ID: fmt.Sprintf("db-%04d", f.next), Region: region, Size: size, Replicas: replicas}
	f.instances[inst.ID], f.byToken[clientToken] = inst, inst.ID
	f.Creates++
	if f.loseNextCreate {
		f.loseNextCreate = false
		return Instance{}, ErrTransient
	}
	return inst, nil
}

func (f *Fake) Get(id string) (Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	inst, ok := f.instances[id]
	if !ok {
		return Instance{}, ErrNotFound
	}
	if f.down[inst.Region] {
		return Instance{}, ErrRegionDown
	}
	return inst, nil
}

func (f *Fake) Update(fence int64, id, size string, replicas int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.guard(fence); err != nil {
		return err
	}
	inst, ok := f.instances[id]
	if !ok {
		return ErrNotFound
	}
	if f.down[inst.Region] {
		return ErrRegionDown
	}
	inst.Size, inst.Replicas = size, replicas
	f.instances[id] = inst
	f.Updates++
	return nil
}

func (f *Fake) Delete(fence int64, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.guard(fence); err != nil {
		return err
	}
	inst, ok := f.instances[id]
	if !ok {
		return ErrNotFound
	}
	if f.down[inst.Region] {
		return ErrRegionDown
	}
	f.remove(id)
	f.Deletes++
	return nil
}
