package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestComposeUpMakesDataDirectories(t *testing.T) {
	x := &fakeExec{}
	o := newOps(t, x)
	o.Root = t.TempDir()
	for project, made := range map[string]bool{"minio": true, "etcd": false} {
		dir := filepath.Join(o.Root, "app", project)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		c := fmt.Sprintf("services:\n  a:\n    user: \"%d:%d\"\n    volumes:\n      - ./config/certs:/certs:ro\n      - ./data:/data\n      - /app/other/x:/x\n", os.Getuid(), os.Getgid())
		if err := os.WriteFile(filepath.Join(dir, "docker-compose.yml"), []byte(c), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := o.ComposeUp(context.Background(), ComposeRequest{Project: project}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(dir, "data")); (err == nil) != made {
			t.Fatalf("%s: %v", project, err)
		}
		for _, no := range []string{filepath.Join(dir, "config"), filepath.Join(o.Root, "app/other")} {
			if _, err := os.Stat(no); err == nil {
				t.Fatalf("%s was made", no)
			}
		}
	}
}
