// Package clock lets tests move time by hand.
package clock

import (
	"sync"
	"time"
)

type Clock interface{ Now() time.Time }

type Real struct{}

func (Real) Now() time.Time { return time.Now() }

type Fake struct {
	mu sync.Mutex
	t  time.Time
}

func NewFake() *Fake { return &Fake{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)} }

func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.mu.Unlock()
}
