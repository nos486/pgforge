package registry

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestPushToRealRegistry pushes a `docker save` archive into registry:2 and
// pulls and runs it with Docker. Opt-in: PGFORGE_IT_DOCKER=1.
func TestPushToRealRegistry(t *testing.T) {
	if os.Getenv("PGFORGE_IT_DOCKER") != "1" {
		t.Skip("set PGFORGE_IT_DOCKER=1 to run against Docker")
	}
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	const src = "busybox:1.37"
	run("pull", "-q", src)
	dir := t.TempDir()
	arch := filepath.Join(dir, "busybox.tar")
	run("save", "-o", arch, src)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	name := fmt.Sprintf("pgforge-it-registry-%d", port)
	run("run", "-d", "--rm", "--name", name, "-p", fmt.Sprintf("127.0.0.1:%d:5000", port), "registry:2")
	defer exec.Command("docker", "rm", "-f", name).Run()
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	for i := 0; ; i++ {
		if resp, err := http.Get(base + "/v2/"); err == nil {
			resp.Body.Close()
			break
		}
		if i > 50 {
			t.Fatal("registry did not start")
		}
		time.Sleep(200 * time.Millisecond)
	}

	a, err := OpenArchive(arch, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	c := &Client{Base: base}
	p, err := c.Push(context.Background(), a, src, "pgforge/busybox", "it")
	if err != nil {
		t.Fatal(err)
	}
	ref := fmt.Sprintf("localhost:%d/%s", port, p.Ref())
	defer exec.Command("docker", "rmi", "-f", ref).Run()
	run("pull", "-q", ref)
	if out := run("run", "--rm", ref, "echo", "pushed"); out != "pushed" {
		t.Fatalf("run: %q", out)
	}
	if id := run("image", "inspect", "-f", "{{.Id}}", ref); id != p.ConfigDigest && id != p.Digest {
		t.Logf("image id %s (config %s, manifest %s)", id, p.ConfigDigest, p.Digest)
	}
}
