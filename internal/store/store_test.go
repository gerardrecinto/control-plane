package store

import (
	"errors"
	"testing"
)

func obj(t, n string) Object {
	return Object{Tenant: t, Name: n, Spec: Spec{Regions: []string{"us-west"}, Replicas: 1, Size: "small"}}
}

func TestGenerationOnlyChangesWithSpec(t *testing.T) {
	s := New(10)
	o, _ := s.Create(obj("a", "db"))
	if o.Generation != 1 {
		t.Fatalf("generation %d", o.Generation)
	}
	o.Status.Phase = "Ready"
	o, _ = s.UpdateStatus(o)
	if o.Generation != 1 {
		t.Fatal("status write must not bump generation")
	}
	o.Spec.Replicas = 3
	o, _ = s.Update(o)
	if o.Generation != 2 {
		t.Fatal("spec change must bump generation")
	}
}

func TestStaleResourceVersionConflicts(t *testing.T) {
	s := New(10)
	a, _ := s.Create(obj("a", "db"))
	b := a
	a.Spec.Replicas = 2
	if _, err := s.Update(a); err != nil {
		t.Fatal(err)
	}
	b.Spec.Replicas = 5
	if _, err := s.Update(b); !errors.Is(err, ErrConflict) {
		t.Fatalf("want conflict, got %v", err)
	}
	if _, err := s.UpdateStatus(b); !errors.Is(err, ErrConflict) {
		t.Fatalf("want conflict on status, got %v", err)
	}
}

func TestQuotaIsPerTenant(t *testing.T) {
	s := New(2)
	s.SetQuota("big", 3)
	for i, n := range []string{"x", "y"} {
		if _, err := s.Create(obj("small", n)); err != nil {
			t.Fatal(i, err)
		}
	}
	if _, err := s.Create(obj("small", "z")); !errors.Is(err, ErrQuota) {
		t.Fatalf("want quota, got %v", err)
	}
	for _, n := range []string{"x", "y", "z"} {
		if _, err := s.Create(obj("big", n)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSameNameInTwoTenantsIsFine(t *testing.T) {
	s := New(5)
	if _, err := s.Create(obj("a", "db")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(obj("b", "db")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(obj("a", "db")); !errors.Is(err, ErrExists) {
		t.Fatal("duplicate in one tenant must fail")
	}
	if len(s.List("a")) != 1 || len(s.List("")) != 2 {
		t.Fatal("list scoping wrong")
	}
}

func TestDeleteWaitsForFinalizers(t *testing.T) {
	s := New(5)
	o, _ := s.Create(obj("a", "db"))
	o.Finalizers = []string{"cleanup"}
	o, _ = s.Update(o)
	if err := s.Delete("a", "db"); err != nil {
		t.Fatal(err)
	}
	cur, err := s.Get("a", "db")
	if err != nil || !cur.Deleting {
		t.Fatal("object should still exist, marked deleting")
	}
	cur.Finalizers = nil
	if _, err := s.Update(cur); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("a", "db"); !errors.Is(err, ErrNotFound) {
		t.Fatal("object should be gone once finalizers are removed")
	}
}

func TestWatchSeesChangesAndReturnedObjectsAreCopies(t *testing.T) {
	s := New(5)
	ch := s.Watch()
	o, _ := s.Create(obj("a", "db"))
	o.Spec.Regions[0] = "mutated"
	got, _ := s.Get("a", "db")
	if got.Spec.Regions[0] != "us-west" {
		t.Fatal("caller mutation leaked into the store")
	}
	ev := <-ch
	if ev.Type != Added || ev.Obj.Key() != "a/db" {
		t.Fatalf("unexpected event %+v", ev)
	}
}
