package agent

import (
	"context"
	"os/exec"
	"strings"
	"testing"
)

func TestUpdateAgent(t *testing.T) {
	x := &fakeExec{out: map[string]string{"docker inspect": "reg:5000/pgforge/pgforge-agent:1\n"}}
	o := &Ops{X: x}
	for _, bad := range []string{"", "reg:5000/pgforge/postgres:18", "reg:5000/evil-pgforge-agent:1", "x/pgforge-agent:1; rm", "-v/pgforge-agent:1"} {
		if err := o.UpdateAgent(context.Background(), AgentUpdateRequest{Image: bad}); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
	if len(x.calls) != 0 {
		t.Fatal("an invalid request reached the host")
	}
	img := "reg:5000/pgforge/pgforge-agent:2@sha256:" + strings.Repeat("a", 64)
	if err := o.UpdateAgent(context.Background(), AgentUpdateRequest{Image: img}); err != nil {
		t.Fatal(err)
	}
	if len(x.calls) != 3 || !strings.Contains(x.calls[1].cmd, "pull --quiet "+img) || !strings.HasSuffix(x.calls[2].cmd, " sh reg:5000/pgforge/pgforge-agent:1") {
		t.Fatalf("%+v", x.calls)
	}
	if out, err := exec.Command("sh", "-n", "-c", agentUpdateScript).CombinedOutput(); err != nil {
		t.Fatalf("script: %v %s", err, out)
	}
}
