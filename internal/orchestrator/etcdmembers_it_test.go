package orchestrator

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestEtcdHTTPMembershipIT drives a real etcd through the JSON gateway:
// learner add, promote, remove. Opt-in: PGFORGE_IT_DOCKER=1 (needs Docker).
func TestEtcdHTTPMembershipIT(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 to run against Docker")
	}
	image := os.Getenv("PGFORGE_IT_ETCD_IMAGE")
	if image == "" {
		image = "gcr.io/etcd-development/etcd:v3.6.6"
	}
	net := fmt.Sprintf("pgforge-it-%d", time.Now().UnixNano())
	docker := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	docker("network", "create", net)
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", net+"-e1", net+"-e2").Run()
		_ = exec.Command("docker", "network", "rm", net).Run()
	})
	start := func(name, cluster, state string, publish bool) {
		args := []string{"run", "-d", "--name", net + "-" + name, "--network", net, "--network-alias", name}
		if publish {
			args = append(args, "-p", "127.0.0.1::2379")
		}
		args = append(args, image, "etcd", "--name", name,
			"--listen-client-urls", "http://0.0.0.0:2379", "--advertise-client-urls", "http://"+name+":2379",
			"--listen-peer-urls", "http://0.0.0.0:2380", "--initial-advertise-peer-urls", "http://"+name+":2380",
			"--initial-cluster", cluster, "--initial-cluster-state", state, "--initial-cluster-token", net)
		docker(args...)
	}
	start("e1", "e1=http://e1:2380", "new", true)
	port := docker("port", net+"-e1", "2379/tcp")
	ep := "http://" + port[strings.LastIndex(port, "\n")+1:]
	e := EtcdHTTP{Client: &http.Client{Timeout: 10 * time.Second}}
	ctx := context.Background()

	var ms []EtcdMember
	var err error
	for i := 0; i < 50; i++ {
		if ms, err = e.Members(ctx, ep); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil || len(ms) != 1 || ms[0].Name != "e1" || ms[0].ID == 0 {
		t.Fatalf("members: %+v %v", ms, err)
	}
	learner, err := e.AddLearner(ctx, ep, "http://e2:2380")
	if err != nil || !learner.IsLearner || learner.ID == 0 {
		t.Fatalf("add learner: %+v %v", learner, err)
	}
	start("e2", "e1=http://e1:2380,e2=http://e2:2380", "existing", false)
	deadline := time.Now().Add(60 * time.Second)
	for {
		err = e.Promote(ctx, ep, learner.ID)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("promote: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err := e.Promote(ctx, ep, learner.ID); err == nil || !strings.Contains(err.Error(), "only promote a learner") {
		t.Fatalf("second promote should say the member is no learner: %v", err)
	}
	ms, _ = e.Members(ctx, ep)
	if len(ms) != 2 || ms[0].IsLearner || ms[1].IsLearner {
		t.Fatalf("after promote: %+v", ms)
	}
	// Right after a change etcd refuses removals for a few seconds
	// ("unhealthy cluster"); Membership retries the same way.
	deadline = time.Now().Add(30 * time.Second)
	for {
		err = e.Remove(ctx, ep, learner.ID)
		if err == nil {
			break
		}
		if !strings.Contains(err.Error(), "unhealthy cluster") || time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if ms, _ = e.Members(ctx, ep); len(ms) != 1 {
		t.Fatalf("after remove: %+v", ms)
	}
}
