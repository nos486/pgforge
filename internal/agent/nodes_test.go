package agent

import (
	"context"
	"strings"
	"testing"
)

func TestComposeDown(t *testing.T) {
	x := &fakeExec{}
	o := &Ops{X: x}
	if err := o.ComposeDown(context.Background(), ComposeDownRequest{Project: "etcd", RemoveData: true}); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(x.lines(), "\n")
	if !strings.Contains(got, "compose --project-directory /app/etcd -f /app/etcd/docker-compose.yml down") ||
		!strings.Contains(got, "find /app/etcd/data -xdev -mindepth 1 -delete") {
		t.Fatalf("unexpected commands:\n%s", got)
	}
	if strings.Index(got, " down ") > strings.Index(got, "find ") {
		t.Fatal("data removed before the stop")
	}
}

func TestComposeDownRefuses(t *testing.T) {
	o := &Ops{X: &fakeExec{}}
	if err := o.ComposeDown(context.Background(), ComposeDownRequest{Project: "bash"}); err == nil {
		t.Fatal("unknown project accepted")
	}
	if err := o.ComposeDown(context.Background(), ComposeDownRequest{Project: "pgbackrest", RemoveData: true}); err == nil {
		t.Fatal("backup repository data removal accepted")
	}
	x := &fakeExec{}
	if err := (&Ops{X: x}).ComposeDown(context.Background(), ComposeDownRequest{Project: "haproxy"}); err != nil {
		t.Fatal(err)
	}
	for _, l := range x.lines() {
		if strings.HasPrefix(l, "find ") {
			t.Fatal("data removed without remove_data")
		}
	}
}
