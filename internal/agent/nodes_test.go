package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestComposeDown(t *testing.T) {
	x := &fakeExec{fail: map[string]error{"docker compose --project-directory /app/postgres": errors.New("still running")}}
	o := &Ops{X: x, Root: t.TempDir()}
	data := filepath.Join(o.Root, "app/postgres/data")
	there := func(when string) {
		t.Helper()
		if _, err := os.Stat(filepath.Join(data, "pgdata/PG_VERSION")); err != nil {
			t.Fatalf("the data is gone %s", when)
		}
	}
	for _, d := range []string{"pgdata/base/1", "wal/pg18", "lost+found"} {
		if err := os.MkdirAll(filepath.Join(data, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(data, "pgdata/PG_VERSION"), []byte("18"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Data goes only after the stop, and only when asked.
	if err := o.ComposeDown(context.Background(), ComposeDownRequest{Project: "postgres", RemoveData: true}); err == nil {
		t.Fatal("no error although the container did not stop")
	}
	there("before the stop")
	x.fail = nil
	if err := o.ComposeDown(context.Background(), ComposeDownRequest{Project: "postgres"}); err != nil {
		t.Fatal(err)
	}
	there("although nobody asked for it")
	// What an agent that restarted left behind.
	if err := os.MkdirAll(filepath.Join(o.Root, "app/etcd/data", trashName, "x-member"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := o.ComposeDown(context.Background(), ComposeDownRequest{Project: "postgres", RemoveData: true}); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(x.lines(), "\n")
	if !strings.Contains(got, "compose --project-directory /app/postgres -f /app/postgres/docker-compose.yml down") {
		t.Fatalf("unexpected commands:\n%s", got)
	}
	if _, err := os.Stat(filepath.Join(data, "pgdata")); err == nil {
		t.Fatal("the data is still there")
	}
	o.ResumeTrash()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		l, err := os.ReadDir(data)
		if err != nil {
			t.Fatal(err)
		}
		_, err = os.Stat(filepath.Join(o.Root, "app/etcd/data", trashName))
		if len(l) == 1 && l[0].Name() == "lost+found" && err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not deleted: %v %v", l, err)
		}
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
}
