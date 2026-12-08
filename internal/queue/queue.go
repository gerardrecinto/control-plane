// Package queue is a work queue with three properties the controller needs: a key is processed by one
// worker at a time, repeated adds collapse, and tenants are served round robin so one noisy tenant
// cannot starve the rest.
package queue

import (
	"strings"
	"sync"
	"time"
)

type delayed struct {
	key string
	due time.Time
}

type Queue struct {
	mu         sync.Mutex
	now        func() time.Time
	tenants    map[string][]string
	ring       []string
	next       int
	queued     map[string]bool
	processing map[string]bool
	dirty      map[string]bool
	delayed    []delayed
	failures   map[string]int
	base, max  time.Duration
}

func New(now func() time.Time) *Queue {
	return &Queue{
		now: now, tenants: map[string][]string{}, queued: map[string]bool{}, processing: map[string]bool{},
		dirty: map[string]bool{}, failures: map[string]int{}, base: 100 * time.Millisecond, max: 5 * time.Minute,
	}
}

func tenantOf(key string) string {
	if i := strings.IndexByte(key, '/'); i >= 0 {
		return key[:i]
	}
	return key
}

func (q *Queue) Add(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.add(key)
}

func (q *Queue) add(key string) {
	if q.processing[key] {
		q.dirty[key] = true // run again after the current attempt finishes
		return
	}
	if q.queued[key] {
		return
	}
	q.queued[key] = true
	t := tenantOf(key)
	if len(q.tenants[t]) == 0 {
		q.ring = append(q.ring, t)
	}
	q.tenants[t] = append(q.tenants[t], key)
}

func (q *Queue) AddAfter(key string, d time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.delayed = append(q.delayed, delayed{key, q.now().Add(d)})
}

// AddRateLimited requeues with exponential backoff: 100ms, 200ms, 400ms ... capped at 5 minutes.
func (q *Queue) AddRateLimited(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := q.failures[key]
	q.failures[key] = n + 1
	d := q.max
	if n < 20 && q.base<<uint(n) < q.max {
		d = q.base << uint(n)
	}
	q.delayed = append(q.delayed, delayed{key, q.now().Add(d)})
}

func (q *Queue) Forget(key string) {
	q.mu.Lock()
	delete(q.failures, key)
	q.mu.Unlock()
}

func (q *Queue) NumRequeues(key string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.failures[key]
}

// Get returns the next key, rotating across tenants. ok is false when nothing is due.
func (q *Queue) Get() (key string, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now()
	kept := q.delayed[:0]
	for _, d := range q.delayed {
		if !d.due.After(now) {
			q.add(d.key)
		} else {
			kept = append(kept, d)
		}
	}
	q.delayed = kept
	if len(q.ring) == 0 {
		return "", false
	}
	idx := q.next % len(q.ring)
	t := q.ring[idx]
	key = q.tenants[t][0]
	q.tenants[t] = q.tenants[t][1:]
	if len(q.tenants[t]) == 0 {
		delete(q.tenants, t)
		q.ring = append(q.ring[:idx], q.ring[idx+1:]...)
		q.next = idx
	} else {
		q.next = idx + 1
	}
	delete(q.queued, key)
	q.processing[key] = true
	return key, true
}

func (q *Queue) Done(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.processing, key)
	if q.dirty[key] {
		delete(q.dirty, key)
		q.add(key)
	}
}

// Len is the number of keys ready now. Pending also counts keys waiting out a delay.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queued)
}

func (q *Queue) Pending() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queued) + len(q.delayed)
}
