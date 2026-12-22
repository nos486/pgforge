package agent

import (
	"context"
	"os/exec"
	"strings"
	"testing"
)

func TestSetHostMemory(t *testing.T) {
	ctx := context.Background()
	x := &fakeExec{out: map[string]string{"docker inspect": "sha256:abc\n", "docker run": "PGFORGE-HUGEPAGES ok 9000\n"}}
	o := &Ops{X: x}
	got, err := o.SetHostMemory(ctx, HostMemoryRequest{NrHugepages: 9000, OvercommitRatio: 88})
	if err != nil || got.HugePagesTotal != 9000 {
		t.Fatalf("%+v %v", got, err)
	}
	if run := x.calls[1].cmd; !strings.Contains(run, " sha256:abc ") || !strings.HasSuffix(run, " sh 9000 88") {
		t.Fatalf("%s", run)
	}
	x.out["docker run"] = "PGFORGE-HUGEPAGES short 12\n"
	if _, err := o.SetHostMemory(ctx, HostMemoryRequest{NrHugepages: 9000}); err == nil || !strings.Contains(err.Error(), "only 12 of 9000") {
		t.Fatalf("got %v", err)
	}
	n := len(x.calls)
	for _, r := range []HostMemoryRequest{{NrHugepages: -1}, {NrHugepages: 1 << 30}, {OvercommitRatio: 20}} {
		if _, err := o.SetHostMemory(ctx, r); err == nil {
			t.Fatalf("%+v accepted", r)
		}
	}
	if len(x.calls) != n {
		t.Fatal("an invalid request reached the host")
	}
	if out, err := exec.Command("sh", "-n", "-c", hostMemoryScript).CombinedOutput(); err != nil {
		t.Fatalf("script: %v %s", err, out)
	}
}

func TestPostgresShm(t *testing.T) {
	x := &fakeExec{out: map[string]string{"docker inspect": "8589934592\n"}}
	if n := (&Ops{X: x}).postgresShmMB(context.Background()); n != 8192 {
		t.Fatalf("%d", n)
	}
	if n := (&Ops{X: &fakeExec{}}).postgresShmMB(context.Background()); n != 0 {
		t.Fatalf("no container: %d", n)
	}
}
