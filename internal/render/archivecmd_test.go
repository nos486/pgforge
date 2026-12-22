package render

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// PostgreSQL archives with a relative path, through the asynchronous push.
// Patroni pushes what an old primary left behind with an absolute path, and
// that push must not need the lock of the new primary.
func TestArchiveCommandBeforeRewind(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pgbackrest"), []byte("#!/bin/sh\necho \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	c := example(t)
	c.Backup.Stanza = "pgf-x"
	cmd := archiveCommand(c)
	for path, want := range map[string]string{
		"pg_wal/00000003000000000000008D":       "--stanza=pgf-x archive-push pg_wal/00000003000000000000008D",
		"/data/pg_wal/00000003000000000000008D": "--stanza=pgf-x --no-archive-async archive-push /data/pg_wal/00000003000000000000008D",
	} {
		sh := exec.Command("sh", "-c", strings.ReplaceAll(cmd, "%p", path))
		sh.Env = []string{"PATH=" + dir + ":" + os.Getenv("PATH")}
		out, err := sh.CombinedOutput()
		if got := strings.TrimSpace(string(out)); err != nil || got != want {
			t.Errorf("%s: got %q, %v", path, got, err)
		}
	}
}
