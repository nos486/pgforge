package agent

import (
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// TestUpgradeScript runs the scripts of the upgrade with a PostgreSQL of this
// machine. pg_upgrade also accepts the same major on both sides.
func TestUpgradeScript(t *testing.T) {
	found, _ := filepath.Glob("/usr/lib/postgresql/*/bin/pg_upgrade")
	if len(found) == 0 {
		t.Skip("no PostgreSQL server on this machine")
	}
	sort.Strings(found)
	major := strings.Split(found[len(found)-1], "/")[4]
	dir, err := os.MkdirTemp("/tmp", "pgu")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	var cred *syscall.SysProcAttr
	if os.Getuid() == 0 { // PostgreSQL refuses to run as root
		u, err := user.Lookup("postgres")
		if err != nil {
			t.Skip("root, and no postgres user")
		}
		uid, _ := strconv.Atoi(u.Uid)
		gid, _ := strconv.Atoi(u.Gid)
		cred = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}}
		if err := os.Chown(dir, uid, gid); err != nil {
			t.Fatal(err)
		}
	}
	run := func(script string) (string, error) {
		cmd := exec.Command("sh", "-ec", script)
		cmd.Dir, cmd.SysProcAttr = dir, cred
		cmd.Env = append(os.Environ(), "D="+dir, "W="+dir+"/wal", "OLD="+major, "NEW="+major, "MODE=link", "PRELOAD=", "INITDB=--locale=C.UTF-8 --encoding=UTF8")
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	// What a server with 64 GB RAM has, and more than this machine can give.
	if out, err := run(`mkdir "$W"; "/usr/lib/postgresql/$OLD/bin/initdb" -D "$D/pgdata" -U postgres --locale=C.UTF-8 --encoding=UTF8 >/dev/null
printf '%s\n' "huge_pages = on" "shared_buffers = 4TB" "synchronous_standby_names = '*'" "logging_collector = on" "archive_mode = on" "archive_command = 'false'" >> "$D/pgdata/postgresql.conf"`); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	out, err := run(upgradeScript + smokeScript)
	if err != nil || !strings.Contains(out, "== analyze ok") {
		t.Fatalf("%v\n%s", err, out)
	}
}
