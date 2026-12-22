package render

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// PostgreSQL archives with a relative path, and retries by itself. Patroni
// pushes what an old primary left behind once, with an absolute path: that
// push waits for the lock of the new primary, and for nothing else.
func TestArchiveCommandBeforeRewind(t *testing.T) {
	c := example(t)
	c.Backup.Stanza = "pgf-x"
	cmd := archiveCommand(c)
	for _, tc := range []struct {
		name, path, err string
		fails, calls    int
		ok              bool
	}{
		{"server", "pg_wal/8D", "LockAcquireError", 1, 1, false},
		{"server ok", "pg_wal/8D", "", 0, 1, true},
		{"rewind waits for the lock", "/data/pg_wal/8D", "[LockAcquireError] raised", 2, 3, true},
		{"rewind, repository away", "/data/pg_wal/8D", "HostConnectError", 9, 1, false},
	} {
		dir := t.TempDir()
		fake := "#!/bin/sh\necho \"$@\" >> " + dir + "/calls\n[ $(wc -l < " + dir + "/calls) -gt $FAILS ] || { echo \"$ERR\" >&2; exit 1; }\n"
		if err := os.WriteFile(filepath.Join(dir, "pgbackrest"), []byte(fake), 0o755); err != nil {
			t.Fatal(err)
		}
		sh := exec.Command("sh", "-c", strings.ReplaceAll(cmd, "%p", tc.path))
		sh.Env = []string{"PATH=" + dir + ":" + os.Getenv("PATH"), "ERR=" + tc.err, "FAILS=" + string(rune('0'+tc.fails))}
		out, err := sh.CombinedOutput()
		calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
		want := strings.Repeat("--stanza=pgf-x archive-push "+tc.path+"\n", tc.calls)
		if (err == nil) != tc.ok || string(calls) != want {
			t.Errorf("%s: %v %s\ncalls %q", tc.name, err, out, calls)
		}
		if !tc.ok && !strings.Contains(string(out), tc.err) {
			t.Errorf("%s: the error is not shown: %q", tc.name, out)
		}
	}
}
