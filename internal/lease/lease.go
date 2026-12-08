// Package lease is leader election with fencing tokens. The token only goes up, and the thing being
// protected (the cloud API) refuses a lower token, so a leader that was paused or partitioned cannot
// write after a new leader has taken over.
package lease

import (
	"sync"
	"time"
)

type Lease struct {
	mu      sync.Mutex
	ttl     time.Duration
	holder  string
	expires time.Time
	token   int64
}

func New(ttl time.Duration) *Lease { return &Lease{ttl: ttl} }

// Acquire takes the lease if it is free, expired, or already ours. A new holder gets a higher token.
func (l *Lease) Acquire(holder string, now time.Time) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.holder == holder {
		l.expires = now.Add(l.ttl)
		return l.token, true
	}
	if l.holder != "" && now.Before(l.expires) {
		return 0, false
	}
	l.holder, l.token, l.expires = holder, l.token+1, now.Add(l.ttl)
	return l.token, true
}

// Renew extends the lease for the holder that owns this token, even if it just expired, as long as
// nobody else has taken it since.
func (l *Lease) Renew(holder string, token int64, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.holder != holder || l.token != token {
		return false
	}
	l.expires = now.Add(l.ttl)
	return true
}

type Elector struct {
	Lease  *Lease
	ID     string
	leader bool
	token  int64
}

// Tick renews or tries to acquire. Call it more often than the TTL.
func (e *Elector) Tick(now time.Time) (leader bool, token int64) {
	if e.leader && !e.Lease.Renew(e.ID, e.token, now) {
		e.leader = false
	}
	if !e.leader {
		if tok, ok := e.Lease.Acquire(e.ID, now); ok {
			e.leader, e.token = true, tok
		}
	}
	return e.leader, e.token
}
