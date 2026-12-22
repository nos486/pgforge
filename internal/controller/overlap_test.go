package controller

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

// ownServers gives the n-th (1 or 2) copy of examples/standard.yaml its own
// name, servers and VIP; only the controller stays shared.
func ownServers(text, name string, n int) string {
	d := strconv.Itoa(n)
	return strings.NewReplacer("name: main", "name: "+name,
		"10.10.0.11", "10.10.0."+d+"11", "10.10.0.12", "10.10.0."+d+"12", "10.10.0.13", "10.10.0."+d+"13",
		"10.10.0.21", "10.10.0."+d+"21", "10.10.0.22", "10.10.0."+d+"22", "10.10.0.6", "10.10.0."+d+"6",
		"10.50.0.100", "10.50.0.10"+d).Replace(text)
}

func TestClustersDoNotShareServers(t *testing.T) {
	ts, s, _, _ := registryServer(t) // stores main
	b, _ := os.ReadFile("../../examples/standard.yaml")
	put := func(name, text, ver string) (int, string) {
		resp, out := req(t, "PUT", ts.URL+"/api/v1/clusters/"+name, []byte(text), map[string]string{"If-Match": ver, "X-PGForge-Reason": "test"})
		return resp.StatusCode, stringify(out)
	}
	good := ownServers(string(b), "second", 1)
	for name, c := range map[string]struct{ text, want string }{
		"same servers":        {strings.Replace(string(b), "name: main", "name: second", 1), `already belongs to cluster`},
		"one database server": {strings.Replace(good, "10.10.0.111", "10.10.0.11", 1), "pg-node1"},
		"one load balancer":   {strings.Replace(good, "10.10.0.121", "10.10.0.21", 1), "lb-a"},
		"backup repository":   {strings.Replace(good, "10.10.0.16", "10.10.0.6", 1), "repo"},
		"same VIP":            {strings.Replace(good, "10.50.0.101", "10.50.0.100", 1), "already the VIP"},
		"VIP is their server": {strings.Replace(good, "10.50.0.101", "10.10.0.11", 1), "is the address of server"},
		"server is their VIP": {strings.Replace(good, "10.10.0.111", "10.50.0.100", 1), "is the VIP of cluster"},
	} {
		if code, out := put("second", c.text, "0"); code != 422 || !strings.Contains(out, c.want) {
			t.Errorf("%s: %d %s", name, code, out)
		}
	}
	if code, out := put("second", good, "0"); code != 200 {
		t.Fatalf("sharing only the controller: %d %s", code, out)
	}
	// Both clusters stay editable, and an edit cannot move onto the other.
	if code, out := put("main", string(b), "1"); code != 200 {
		t.Fatalf("main: %d %s", code, out)
	}
	if code, _ := put("second", strings.Replace(good, "10.10.0.111", "10.10.0.11", 1), "1"); code != 422 {
		t.Fatalf("an edit moved onto another cluster: %d", code)
	}

	// Two repositories on the shared controller need separate instances.
	onController := func(text, repo string) string {
		return strings.Replace(strings.Replace(text, "roles: [controller]", "roles: [controller, repo]", 1),
			"  - {name: repo, ip: "+repo+", roles: [repo], ram_mb: 8192, cpus: 4}\n", "", 1)
	}
	mainRepo, secondRepo := onController(string(b), "10.10.0.6"), onController(good, "10.10.0.16")
	if code, out := put("main", mainRepo, "2"); code != 200 {
		t.Fatalf("repository on the shared controller: %d %s", code, out)
	}
	if code, out := put("second", good, "1"); code != 200 {
		t.Fatalf("second next to it: %d %s", code, out)
	}
	if code, out := put("second", secondRepo, "2"); code != 422 || !strings.Contains(out, "both use it for repo") {
		t.Fatalf("two repositories on one server: %d %s", code, out)
	}
	own := strings.Replace(secondRepo, "backup:\n", "backup:\n  own_instance: true\n", 1)
	if !strings.Contains(own, "own_instance") {
		t.Fatal("the example has no backup section")
	}
	if code, _ := put("second", own, "2"); code != 422 {
		t.Fatalf("two repositories on one port: %d", code)
	}
	if code, out := put("fourth", strings.NewReplacer("name: second", "name: fourth", "network:\n", "network:\n  ports: {pgbackrest: 8433}\n",
		"10.10.0.1", "10.10.9.1", "10.50.0.101", "10.50.0.109").Replace(own), "0"); code != 200 {
		t.Fatalf("a repository of its own: %d %s", code, out)
	}
	// Two that an older version stored can both still be changed and applied.
	if _, err := s.Store.PutCluster(context.Background(), "second", secondRepo, 2, "t", "old version"); err != nil {
		t.Fatal(err)
	}
	for text := range map[string]bool{mainRepo: true, secondRepo: true} {
		c, _, err := parseSpec(strings.NewReader(text))
		if err != nil {
			t.Fatal(err)
		}
		if rep := s.report(context.Background(), c); rep.Blocked || !strings.Contains(fmt.Sprint(rep.Findings), "both use it for repo") {
			t.Errorf("%s: want a warning only: %+v", c.Name, rep.Findings)
		}
	}
	if code, out := put("main", mainRepo, "3"); code != 200 {
		t.Fatalf("main is locked out: %d %s", code, out)
	}
	if code, out := put("second", secondRepo, "3"); code != 200 {
		t.Fatalf("second is locked out: %d %s", code, out)
	}

	// An overlap stored by an older version: the first cluster keeps working
	// with a warning, the later one is refused until it moves away.
	ctx := context.Background()
	bad := strings.Replace(string(b), "name: main", "name: third", 1)
	if _, err := s.Store.PutCluster(ctx, "third", bad, 0, "t", "old version"); err != nil {
		t.Fatal(err)
	}
	for text, blocked := range map[string]bool{mainRepo: false, bad: true} {
		c, _, err := parseSpec(strings.NewReader(text))
		if err != nil {
			t.Fatal(err)
		}
		fs := s.overlap(ctx, c)
		if len(fs) == 0 || spec.Blocked(fs) != blocked {
			t.Errorf("%s: blocked should be %v: %v", c.Name, blocked, fs)
		}
	}
}
