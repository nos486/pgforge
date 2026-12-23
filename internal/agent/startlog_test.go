package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The lines are from PostgreSQL 16.
const (
	logNoPages = `2026-12-23 07:09:29,100 INFO: starting as a secondary
2026-12-23 07:09:29.431 UTC [17740] FATAL:  could not map anonymous shared memory: Cannot allocate memory
2026-12-23 07:09:29.431 UTC [17740] HINT:  This error usually means that PostgreSQL's request for a shared memory segment exceeded available memory, swap space, or huge pages.
2026-12-23 07:09:29.432 UTC [17740] LOG:  database system is shut down
2026-12-23 07:09:39.447 UTC [17743] FATAL:  could not map anonymous shared memory: Cannot allocate memory
2026-12-23 07:09:39.448 UTC [17743] LOG:  database system is shut down
`
	logBadConf = `2026-12-23 07:09:29.462 GMT [17746] LOG:  unrecognized configuration parameter "bogus" in file "/x/postgresql.conf" line 835
2026-12-23 07:09:29.462 GMT [17746] FATAL:  configuration file "/x/postgresql.conf" contains errors
`
	logNoCheckpoint = `2026-12-23 07:09:29.488 UTC [17751] LOG:  starting PostgreSQL 16.16
2026-12-23 07:09:29.491 UTC [17755] LOG:  invalid checkpoint record
2026-12-23 07:09:29.491 UTC [17755] PANIC:  could not locate a valid checkpoint record
2026-12-23 07:09:29.492 UTC [17751] LOG:  startup process (PID 17755) was terminated by signal 6: Aborted
2026-12-23 07:09:29.492 UTC [17751] LOG:  shutting down due to startup process failure
2026-12-23 07:09:29.493 UTC [17751] LOG:  database system is shut down
`
	// A long recovery: clients are refused, and the WAL receiver has no source.
	logSlow = `2026-12-23 07:09:29.533 UTC [17768] LOG:  entering standby mode
2026-12-23 07:09:29.539 UTC [17769] FATAL:  could not connect to the primary server: connection to server at "127.0.0.1", port 1 failed: Connection refused
	Is the server running on that host and accepting TCP/IP connections?
2026-12-23 07:09:30.539 UTC [17780] postgres@postgres/[unknown] 127.0.0.1 FATAL:  the database system is starting up
2026-12-23 07:09:34.546 UTC [17771] FATAL:  could not connect to the primary server: connection to server at "127.0.0.1", port 1 failed: Connection refused
2026-12-23 07:09:41.515 UTC [17764] LOG:  received smart shutdown request
2026-12-23 07:09:41.521 UTC [17764] LOG:  database system is shut down
`
)

func TestStartFailures(t *testing.T) {
	for _, c := range []struct {
		name, log string
		container bool
		n         int
		want      string
	}{
		{"huge pages", logNoPages, true, 2, "or huge pages."},
		{"configuration", logBadConf, true, 1, `parameter "bogus"`},
		{"no checkpoint", logNoCheckpoint, false, 1, "PANIC: could not locate a valid checkpoint record"},
		{"slow", logSlow, false, 0, ""},
		{"slow, without the log collector", logSlow, true, 0, ""},
	} {
		got := startFailures(c.log, c.container)
		if len(got) != c.n || c.n > 0 && !strings.Contains(got[0].Message, c.want) {
			t.Errorf("%s: %+v", c.name, got)
		}
	}
}

func TestStartLog(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, pgLogDirHost)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dir, "postgresql-Wed-07.log"), []byte(logNoCheckpoint), 0o600)
	x := &fakeExec{out: map[string]string{"sh -c docker logs": logNoPages}}
	u := &Upgrade{B: &Backup{X: x, Root: root}}
	l, err := u.StartLog(context.Background())
	if err != nil || len(l.Failures) != 3 || !strings.Contains(l.Tail, "[17743]") || l.Failures[1].At == l.Failures[2].At {
		t.Fatalf("%v %+v", err, l)
	}
}

func TestStartLogDataOfAnotherCluster(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, patroniLogHost)
	_ = os.MkdirAll(filepath.Dir(p), 0o755)
	_ = os.WriteFile(p, []byte("2026-12-23 11:20:01,123 INFO: No PostgreSQL configuration items changed\n"+
		"2026-12-23 11:20:02,456 CRITICAL: system ID mismatch, node n1 belongs to a different cluster: 7586 != 7587\n"), 0o600)
	u := &Upgrade{B: &Backup{X: &fakeExec{}, Root: root}}
	l, err := u.StartLog(context.Background())
	if err != nil || len(l.Failures) != 1 || !l.Failures[0].Final || !strings.Contains(l.Failures[0].Message, "node n1 belongs to a different cluster") {
		t.Fatalf("%v %+v", err, l)
	}
}
