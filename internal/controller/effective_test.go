package controller

import (
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestEffective(t *testing.T) {
	c, err := spec.Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Parameters["work_mem"] = "32MB"
	for i := range c.Servers {
		if c.Servers[i].Name == "pg-node3" {
			c.Servers[i].Overrides = map[string]string{"work_mem": "64MB"}
		}
	}
	c.DBRoleSettings = []spec.DBRoleSetting{
		{Database: "app", Parameters: map[string]string{"work_mem": "16MB"}},
		{Role: "reporting", Parameters: map[string]string{"work_mem": "256MB"}},
		{Database: "app", Role: "reporting", Parameters: map[string]string{"work_mem": "128MB"}},
	}
	got := func(db, role string) map[string]string {
		_, nodes, err := Effective(c, "work_mem", "4096", db, role)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, n := range nodes {
			out[n.Node] = n.Value + "/" + n.Source.Layer
		}
		return out
	}
	cases := []struct{ db, role, node1, node3 string }{
		{"", "", "32MB/cluster", "64MB/node"},
		{"app", "", "16MB/database", "16MB/database"},
		{"other", "reporting", "256MB/role", "256MB/role"},
		{"app", "reporting", "128MB/role-in-database", "128MB/role-in-database"},
		{"app", "app", "16MB/database", "16MB/database"},
	}
	for _, tc := range cases {
		g := got(tc.db, tc.role)
		if g["pg-node1"] != tc.node1 || g["pg-node3"] != tc.node3 {
			t.Errorf("%s/%s: %v", tc.db, tc.role, g)
		}
	}
	layers, nodes, _ := Effective(c, "shared_preload_libraries", "", "", "")
	if len(layers) != 1 || layers[0].Layer != "pgforge-default" || nodes[0].Source.Layer != "pgforge-default" {
		t.Fatalf("pgforge default: %+v", layers)
	}
}
