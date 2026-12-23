package controller

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/store"
)

// The first pull of a server that was just added is not refused.
func TestRegistryKnowsAServerThatJustJoined(t *testing.T) {
	old := registryRecheck
	registryRecheck = 0
	t.Cleanup(func() { registryRecheck = old })
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	raw, err := os.ReadFile("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s, ctx := &Server{Store: st}, context.Background()
	if _, err := st.PutCluster(ctx, "main", string(raw), 0, "t", "t"); err != nil {
		t.Fatal(err)
	}
	c, _, err := parseSpec(strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	ip := c.Servers[0].IP
	if _, ok := s.nodeOf(ctx, "10.99.0.9"); ok {
		t.Fatal("unknown address")
	}
	if _, ok := s.nodeOf(ctx, ip); !ok {
		t.Fatal("a server of the cluster")
	}
	moved := strings.ReplaceAll(string(raw), ip+"\n", "10.99.0.9\n")
	moved = strings.ReplaceAll(moved, ip+",", "10.99.0.9,")
	if _, err := st.PutCluster(ctx, "main", moved, 1, "t", "t"); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.nodeOf(ctx, "10.99.0.9"); !ok {
		t.Fatal("the new server is not known")
	}
}
