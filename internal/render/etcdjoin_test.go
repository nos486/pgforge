package render

import (
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestEtcdJoinRendersExistingState(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Servers[2].EtcdJoin = true
	for i, want := range []string{"new", "new", "existing"} {
		files, err := Server(c, c.Servers[i])
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			if f.Path == "/app/etcd/config/etcd.yml" && !strings.Contains(string(f.Content), "initial-cluster-state: "+want+"\n") {
				t.Fatalf("%s: want %s:\n%s", c.Servers[i].Name, want, f.Content)
			}
		}
	}
}
