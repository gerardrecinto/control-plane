// Package store is the desired-state database: versioned objects, optimistic concurrency,
// finalizers, per-tenant quotas and a watch stream. It plays the role of the API server.
package store

import (
	"errors"
	"reflect"
	"sort"
	"sync"
)

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("resource version conflict")
	ErrExists   = errors.New("already exists")
	ErrQuota    = errors.New("tenant quota exceeded")
)

type Spec struct {
	Regions  []string // preference order, first healthy region wins
	Replicas int
	Size     string
}

type Condition struct{ Type, Reason, Message string }

type Pending struct{ Region, ID string }

type Status struct {
	Phase              string
	ObservedGeneration int64
	Region, CloudID    string
	Epoch              int // bumped before every re-creation so each creation has its own idempotency token
	Conditions         []Condition
	PendingDeletes     []Pending // instances left behind in a region that was down during failover
}

type Object struct {
	Tenant, Name    string
	Spec            Spec
	Status          Status
	Generation      int64 // changes only when Spec changes
	ResourceVersion int64 // changes on every write
	Finalizers      []string
	Deleting        bool
}

func (o Object) Key() string { return o.Tenant + "/" + o.Name }

func (o Object) clone() Object {
	o.Spec.Regions = append([]string(nil), o.Spec.Regions...)
	o.Finalizers = append([]string(nil), o.Finalizers...)
	o.Status.Conditions = append([]Condition(nil), o.Status.Conditions...)
	o.Status.PendingDeletes = append([]Pending(nil), o.Status.PendingDeletes...)
	return o
}

type EventType string

const (
	Added    EventType = "added"
	Modified EventType = "modified"
	Deleted  EventType = "deleted"
)

type Event struct {
	Type EventType
	Obj  Object
}

type Store struct {
	mu           sync.Mutex
	objs         map[string]Object
	rv           int64
	defaultQuota int
	quota        map[string]int
	subs         []chan Event
}

func New(defaultQuota int) *Store {
	return &Store{objs: map[string]Object{}, defaultQuota: defaultQuota, quota: map[string]int{}}
}

func (s *Store) SetQuota(tenant string, n int) {
	s.mu.Lock()
	s.quota[tenant] = n
	s.mu.Unlock()
}

func (s *Store) emit(t EventType, o Object) {
	for _, ch := range s.subs {
		select {
		case ch <- Event{t, o.clone()}:
		default: // slow consumer: it will catch up on the next resync, state is level-triggered
		}
	}
}

// Watch returns a stream of changes. Delivery is best effort; consumers must also resync.
func (s *Store) Watch() <-chan Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan Event, 1024)
	s.subs = append(s.subs, ch)
	return ch
}

func (s *Store) tenantCount(tenant string) int {
	n := 0
	for _, o := range s.objs {
		if o.Tenant == tenant {
			n++
		}
	}
	return n
}

func (s *Store) Create(o Object) (Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.objs[o.Key()]; ok {
		return Object{}, ErrExists
	}
	limit, ok := s.quota[o.Tenant]
	if !ok {
		limit = s.defaultQuota
	}
	if s.tenantCount(o.Tenant) >= limit {
		return Object{}, ErrQuota
	}
	s.rv++
	o.Generation, o.ResourceVersion = 1, s.rv
	o.Status, o.Deleting = Status{Phase: "Pending"}, false
	o = o.clone()
	s.objs[o.Key()] = o
	s.emit(Added, o)
	return o.clone(), nil
}

func (s *Store) Get(tenant, name string) (Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.objs[tenant+"/"+name]
	if !ok {
		return Object{}, ErrNotFound
	}
	return o.clone(), nil
}

// List returns objects for one tenant, or all tenants when tenant is empty.
func (s *Store) List(tenant string) []Object {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Object
	for _, o := range s.objs {
		if tenant == "" || o.Tenant == tenant {
			out = append(out, o.clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key() < out[j].Key() })
	return out
}

// Update writes spec and finalizers. Status in the argument is ignored. When an object that is being
// deleted has no finalizers left, it is removed.
func (s *Store) Update(o Object) (Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.objs[o.Key()]
	if !ok {
		return Object{}, ErrNotFound
	}
	if o.ResourceVersion != cur.ResourceVersion {
		return Object{}, ErrConflict
	}
	if !reflect.DeepEqual(cur.Spec, o.Spec) {
		cur.Generation++
	}
	cur.Spec, cur.Finalizers = o.Spec, o.Finalizers
	s.rv++
	cur.ResourceVersion = s.rv
	cur = cur.clone()
	if cur.Deleting && len(cur.Finalizers) == 0 {
		delete(s.objs, cur.Key())
		s.emit(Deleted, cur)
		return cur, nil
	}
	s.objs[cur.Key()] = cur
	s.emit(Modified, cur)
	return cur.clone(), nil
}

// UpdateStatus writes status only. It never changes Generation.
func (s *Store) UpdateStatus(o Object) (Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.objs[o.Key()]
	if !ok {
		return Object{}, ErrNotFound
	}
	if o.ResourceVersion != cur.ResourceVersion {
		return Object{}, ErrConflict
	}
	cur.Status = o.Status
	s.rv++
	cur.ResourceVersion = s.rv
	cur = cur.clone()
	s.objs[cur.Key()] = cur
	s.emit(Modified, cur)
	return cur.clone(), nil
}

// Delete marks the object as deleting. It disappears once its finalizers are gone.
func (s *Store) Delete(tenant, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.objs[tenant+"/"+name]
	if !ok {
		return ErrNotFound
	}
	s.rv++
	cur.ResourceVersion = s.rv
	if len(cur.Finalizers) == 0 {
		delete(s.objs, cur.Key())
		s.emit(Deleted, cur)
		return nil
	}
	cur.Deleting = true
	s.objs[cur.Key()] = cur
	s.emit(Modified, cur)
	return nil
}
