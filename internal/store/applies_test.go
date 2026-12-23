package store

import (
	"context"
	"testing"
	"time"
)

func TestLinkedVersionsCountAsApplied(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Now()
	for _, c := range []string{"a", "b"} {
		if err := s.AddApply(ctx, Apply{Job: c, Cluster: c, Version: 3, Kind: "apply", Started: now, Finished: now, OK: true}); err != nil {
			t.Fatal(err)
		}
	}
	// a: 3 -> 4 -> 6 by two jobs; b: the job started from 4, which was never applied.
	for _, l := range []struct {
		c        string
		from, to int
	}{{"a", 4, 6}, {"a", 3, 4}, {"b", 4, 5}, {"b", 3, 3}} {
		if err := s.LinkApplied(ctx, l.c, l.from, l.to); err != nil {
			t.Fatal(err)
		}
	}
	applied, _, err := s.LatestApplies(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if applied["a"].Version != 6 || applied["b"].Version != 3 {
		t.Fatalf("a=%d b=%d, want 6 and 3", applied["a"].Version, applied["b"].Version)
	}
}

// Only a rollout makes a version the one that runs. A restart changes no
// file, and going back to an older version forgets what was built on it.
func TestAppliedVersion(t *testing.T) {
	ctx := t.Context()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	at := time.Now().Add(-time.Hour)
	add := func(kind string, version int) {
		t.Helper()
		at = at.Add(time.Minute)
		if err := s.AddApply(ctx, Apply{Job: at.String(), Cluster: "main", Version: version, Kind: kind, Started: at, Finished: at.Add(time.Second), OK: true}); err != nil {
			t.Fatal(err)
		}
	}
	want := func(version int, kind string) {
		t.Helper()
		applied, _, err := s.LatestApplies(ctx)
		if a := applied["main"]; err != nil || a.Version != version || a.Kind != kind {
			t.Fatalf("version %d by %s, want %d by %s (%v)", a.Version, a.Kind, version, kind, err)
		}
	}
	add("apply", 3)
	add("restart", 5) // 4 and 5 are saved and not rolled out
	want(3, "restart")
	add("config", 6) // on top of 5
	if err := s.LinkApplied(ctx, "main", 5, 6); err != nil {
		t.Fatal(err)
	}
	want(3, "config")
	add("apply", 6)
	add("config", 7)
	if err := s.LinkApplied(ctx, "main", 6, 7); err != nil {
		t.Fatal(err)
	}
	want(7, "config")
	add("apply", 6)
	want(6, "apply")
}
