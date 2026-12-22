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
