package controller

import (
	"os"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Two clusters of one controller: its firewall lets the servers of both in.
func TestControllerFirewallCoversItsOtherClusters(t *testing.T) {
	ts, s, _, _ := registryServer(t)
	b, _ := os.ReadFile("../../examples/standard.yaml")
	text := strings.Replace(string(b), "name: main", "name: second", 1)
	text = strings.ReplaceAll(text, "10.10.0.11", "10.10.0.111")
	if resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/second", []byte(text), map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"}); resp.StatusCode != 200 {
		t.Fatalf("put: %d %v", resp.StatusCode, out)
	}
	render.SameController = s.SameController
	defer func() { render.SameController = nil }()
	c, _, err := parseSpec(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	for _, sv := range c.Servers {
		files, err := render.Server(c, sv)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			if f.Path == render.NftablesPath && strings.Contains(string(f.Content), "10.10.0.111") != sv.Has(spec.RoleController) {
				t.Errorf("%s: only the controller serves the other cluster\n%s", sv.Name, f.Content)
			}
		}
	}
}
