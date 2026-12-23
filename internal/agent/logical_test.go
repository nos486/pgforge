package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
	"github.com/nos486/pgforge/internal/render"
)

func TestSealedFile(t *testing.T) {
	seal := func(b []byte) []byte {
		var out bytes.Buffer
		w, err := newSealWriter(&out, "key")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(b); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}
	open := func(b []byte, key string) ([]byte, error) {
		r, err := newSealReader(bytes.NewReader(b), key)
		if err != nil {
			return nil, err
		}
		return io.ReadAll(r)
	}
	for _, n := range []int{0, 1, sealBlock - 1, sealBlock, sealBlock + 1, 3 * sealBlock} {
		plain := bytes.Repeat([]byte("abcdefg"), n/7+1)[:n]
		got, err := open(seal(plain), "key")
		if err != nil || !bytes.Equal(got, plain) {
			t.Fatalf("%d bytes: %v", n, err)
		}
	}
	const head, block = len(sealMagic) + 32, sealBlock + 16
	b := seal(bytes.Repeat([]byte("x"), 3*sealBlock))
	swapped := append(append(append(bytes.Clone(b[:head]), b[head+block:head+2*block]...), b[head:head+block]...), b[head+2*block:]...)
	flipped := bytes.Clone(b)
	flipped[head+5] ^= 1
	for name, x := range map[string][]byte{"last block cut": b[:head+2*block], "cut in a block": b[:len(b)-9], "only the head": b[:head],
		"empty": nil, "reordered": swapped, "changed": flipped, "extended": append(bytes.Clone(b), 0), "plain": []byte(strings.Repeat("plain ", 100))} {
		if _, err := open(x, "key"); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := open(b, "other"); err == nil {
		t.Error("another key: accepted")
	}
}

// storeTestBackup puts a finished table backup with the pieces into the store.
func storeTestBackup(t *testing.T, l *Logical, id, name string, ok bool, pieces ...string) {
	t.Helper()
	m := &LogicalManifest{ID: id, Level: LevelTable, Name: name, Test: &LogicalTest{OK: ok}}
	tb := &TableBackup{Table: &pgcopy.Table{}}
	for _, p := range pieces {
		sha := strings.Repeat(p, 64)
		tb.Stored = append(tb.Stored, StoredPiece{SHA256: sha})
		path := l.piecePath(sha, false)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(p), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	m.Tables = []*TableBackup{tb}
	if err := os.MkdirAll(l.dir(id), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := l.writeManifest(m); err != nil {
		t.Fatal(err)
	}
}

func TestLogicalRetention(t *testing.T) {
	l := &Logical{B: &Backup{X: OSExec{}, Root: t.TempDir()}}
	storeTestBackup(t, l, "20260101-000000-aaaaaa", "daily", true, "a", "b")
	storeTestBackup(t, l, "20260102-000000-aaaaaa", "daily", true, "b", "c")
	storeTestBackup(t, l, "20260103-000000-aaaaaa", "daily", false, "c", "d")
	storeTestBackup(t, l, "20260104-000000-aaaaaa", "daily", true, "e")
	storeTestBackup(t, l, "20250101-000000-aaaaaa", "", true, "f") // by hand: stays
	if err := os.MkdirAll(l.dir("20260105-000000-aaaaaa"), 0o700); err != nil {
		t.Fatal(err)
	}
	have := func(p string) bool {
		_, err := os.Stat(l.piecePath(strings.Repeat(p, 64), false))
		return err == nil
	}
	// A backup that failed its test does not push out a good one.
	if err := l.expire(&op{l: l, run: &LogicalRun{}}, "daily", 2); err != nil {
		t.Fatal(err)
	}
	list, _ := l.List()
	var ids []string
	for _, b := range list {
		ids = append(ids, b.ID[:8])
	}
	if got := strings.Join(ids, " "); got != "20260104 20260103 20260102 20250101" {
		t.Fatal(got)
	}
	if have("a") || !have("b") || !have("c") || !have("d") || !have("e") || !have("f") {
		t.Fatal("wrong pieces removed")
	}
	if _, err := os.Stat(l.dir("20260105-000000-aaaaaa")); !os.IsNotExist(err) {
		t.Fatal("incomplete backup kept")
	}
	if err := l.Delete("20260102-000000-aaaaaa"); err != nil {
		t.Fatal(err)
	}
	if have("b") || !have("c") {
		t.Fatal("shared piece removed or own piece kept")
	}
	if err := l.Delete("20260102-000000-aaaaaa"); !errors.Is(err, ErrNoLogicalBackup) {
		t.Fatal(err)
	}
	if err := l.Delete("../../x"); err == nil {
		t.Fatal("path accepted")
	}
	// No piece is removed while a manifest cannot be read.
	if err := os.WriteFile(filepath.Join(l.dir("20260104-000000-aaaaaa"), "manifest.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := l.sweep(); err == nil || !have("e") {
		t.Fatal("swept with a damaged manifest", err)
	}
}

// A piece that a test cannot read is put aside: every later backup with the
// same rows would refer to it.
func TestLogicalDamagedPiece(t *testing.T) {
	for _, pass := range []string{"", "secret"} {
		for name, harm := range map[string]func([]byte) []byte{
			"cut":     func(b []byte) []byte { return b[:len(b)/2] },
			"empty":   func(b []byte) []byte { return nil },
			"changed": func(b []byte) []byte { b[len(b)-20] ^= 0x40; return b },
		} {
			l := &Logical{B: &Backup{X: OSExec{}, Root: t.TempDir()}}
			o := &op{l: l, run: &LogicalRun{}, conn: LogicalConn{Cipher: pass}}
			rows := strings.Repeat("some rows of a table\n", 5000)
			store := func() StoredPiece {
				dw := pgcopy.NewDigestWriter()
				size, err := writeStored(filepath.Join(l.B.Root, "tmp"), pass, true, func(w io.Writer) error {
					_, err := io.WriteString(io.MultiWriter(dw, w), rows)
					return err
				}, func() string { return l.piecePath(dw.SHA256(), pass != "") })
				if err != nil {
					t.Fatal(err)
				}
				return StoredPiece{SHA256: dw.SHA256(), Size: size, Digest: dw.Digest()}
			}
			sp := store()
			m := &LogicalManifest{ID: "20260101-000000-aaaaaa", Level: LevelTable, Encrypted: pass != "", Tables: []*TableBackup{{Table: &pgcopy.Table{}, Stored: []StoredPiece{sp}}}}
			if err := os.MkdirAll(l.dir(m.ID), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := l.writeManifest(m); err != nil {
				t.Fatal(err)
			}
			read := func() error { return o.readPieces(t.Context(), m, nil, 1) }
			if err := read(); err != nil {
				t.Fatal(err)
			}
			p := l.piecePath(sp.SHA256, pass != "")
			raw, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, harm(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			if err = l.setAside(m, read()); err == nil || !strings.Contains(err.Error(), "damaged") || !strings.Contains(err.Error(), "stores it again") {
				t.Fatalf("%s (%q): %v", name, pass, err)
			}
			if err := l.sweep(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(p + damagedSuffix); err != nil {
				t.Fatalf("%s: removed while a backup refers to it: %v", name, err)
			}
			if err = l.setAside(m, read()); err == nil || !strings.Contains(err.Error(), "damaged") {
				t.Fatalf("%s: %v", name, err)
			}
			if store(); read() != nil { // the next backup
				t.Fatalf("%s: not whole again", name)
			}
			// A read that was stopped says nothing about the piece.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := l.setAside(m, o.readPieces(ctx, m, nil, 1)); err == nil || strings.Contains(err.Error(), "damaged") {
				t.Fatalf("%s: %v", name, err)
			}
		}
	}
}

func TestLogicalRequests(t *testing.T) {
	good := LogicalConn{Hosts: []string{"10.0.0.1"}, Port: 5432, Password: "p", Image: "reg/pg:18"}
	for _, r := range []LogicalBackupRequest{
		{Conn: good, Level: LevelDatabase, Database: "template1"},
		{Conn: good, Level: LevelDatabase, Database: "a", Tables: []pgcopy.Rel{{Schema: "a", Name: "b"}}},
		{Conn: good, Level: LevelTable, Database: "a"},
		{Conn: good, Level: "server", Database: "a"},
		{Conn: good, Level: LevelDatabase, Database: "a", Workers: 99},
		{Conn: good, Level: LevelDatabase, Database: "a", Name: "../x"},
		{Conn: LogicalConn{Hosts: []string{"db -x"}, Port: 5432, Password: "p", Image: "reg/pg:18"}, Level: LevelDatabase, Database: "a"},
		{Conn: LogicalConn{Hosts: []string{"10.0.0.1"}, Port: 5432, Password: "a\nb", Image: "reg/pg:18"}, Level: LevelDatabase, Database: "a"},
		{Conn: LogicalConn{Hosts: []string{"10.0.0.1"}, Port: 5432, Password: "p", Image: "--privileged"}, Level: LevelDatabase, Database: "a"},
	} {
		if err := r.Validate(); err == nil {
			t.Errorf("accepted: %+v", r)
		}
	}
	r := LogicalBackupRequest{Conn: good, Level: LevelDatabase, Database: "a"}
	if err := r.Validate(); err != nil || r.Workers != 4 {
		t.Fatal(err, r.Workers)
	}
	side := good
	side.Side = true
	for _, r := range []LogicalRestoreRequest{{Conn: good, Mode: "swap"}, {Conn: side, Mode: RestoreCopy}, {Conn: good, Mode: RestoreCopy, Database: "a\x00"}} {
		if err := r.Validate(); err == nil {
			t.Errorf("accepted: %+v", r)
		}
	}
}

func TestParseTOC(t *testing.T) {
	toc := parseTOC(`;
; Archive created at 2026-12-22 10:00:00 UTC
5; 2615 2200 SCHEMA - public pg_database_owner
4012; 0 16400 TABLE DATA od d we ird app
3999; 1259 16400 TABLE public orders app
`)
	if len(toc) != 3 || toc[1].id != 4012 || !toc[1].data || toc[1].rest != "od d we ird app" || toc[2].data {
		t.Fatalf("%+v", toc)
	}
}

func TestSamplePieces(t *testing.T) {
	var ts []*TableBackup
	for range 3 {
		x := &TableBackup{Table: &pgcopy.Table{}}
		for range 50 {
			x.Pieces = append(x.Pieces, pgcopy.Piece{Size: 10})
		}
		ts = append(ts, x)
	}
	ts = append(ts, &TableBackup{Table: &pgcopy.Table{}}) // an empty partitioned table
	only := samplePieces(ts, 200)
	per := map[int]int{}
	for j := range only {
		per[j.table]++
	}
	if len(only) != 20 || per[0] == 0 || per[1] == 0 || per[2] == 0 {
		t.Fatal(len(only), per)
	}
	if n := len(samplePieces(ts, 1)); n != 3 { // at least one piece of every table
		t.Fatal(n)
	}
}

func TestLogicalSchedules(t *testing.T) {
	root := t.TempDir()
	l := &Logical{B: &Backup{X: OSExec{}, Root: root}}
	put := func(j render.LogicalJobs) {
		b, _ := json.Marshal(j)
		p := filepath.Join(root, render.LogicalJobsPath)
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	l.Tick(time.Now()) // no file yet
	job := render.LogicalJob{Name: "orders", Level: LevelTable, Database: "shop", Tables: []string{"public.orders"}, Schedule: "30 3 * * *", Keep: 2}
	put(render.LogicalJobs{Timezone: "Asia/Tehran", Jobs: []render.LogicalJob{job}}) // no servers: cannot start
	l.run = &LogicalRun{Status: PITRRunning, Kind: "restore"}
	l.loaded, l.schedules = true, map[string]*ScheduleResult{}
	at := time.Date(2026, 1, 2, 0, 0, 5, 0, time.UTC) // 03:30 in Tehran
	l.Tick(at.Add(-time.Minute))
	if len(l.queue) != 0 {
		t.Fatal("queued at another time")
	}
	l.Tick(at)
	l.Tick(at)
	if len(l.queue) != 1 {
		t.Fatalf("queue %d, want one waiting for the running operation", len(l.queue))
	}
	l.run.Status = PITRDone
	l.next()
	st := l.Status(at)
	if s := st.Schedules["orders"]; len(l.queue) != 0 || s == nil || s.OK || s.Error == "" {
		t.Fatalf("a schedule that cannot start is not recorded: %+v", s)
	}
	if n := st.Next["orders"]; !n.Equal(time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)) {
		t.Fatal(n)
	}
	var m bytes.Buffer
	l.WriteMetrics(&m, at)
	if !strings.Contains(m.String(), `pgforge_logical_backup_last_run_ok{schedule="orders"} 0`) {
		t.Fatal(m.String())
	}
	put(render.LogicalJobs{})
	m.Reset()
	if l.WriteMetrics(&m, at); m.Len() != 0 {
		t.Fatal("metrics of a removed schedule")
	}
	// After a restart, an operation that was running has failed, and its
	// programs and files are gone once Docker answers.
	l.run.Status = PITRRunning
	l.save()
	work := l.B.path(l.work())
	if err := os.MkdirAll(work, 0o700); err != nil {
		t.Fatal(err)
	}
	l.Tick(at.Add(time.Minute))
	if _, err := os.Stat(work); err != nil {
		t.Fatal("the files of a running operation are removed")
	}
	up := false
	var calls []string
	again := &Logical{B: l.B, Docker: func(ctx context.Context, args ...string) *exec.Cmd {
		calls = append(calls, strings.Join(args, " "))
		if !up {
			return exec.CommandContext(ctx, "false")
		}
		return exec.CommandContext(ctx, "true")
	}}
	again.Tick(at.Add(time.Minute))
	if _, err := os.Stat(work); err != nil {
		t.Fatal("cleaned without Docker")
	}
	up = true
	again.Tick(at.Add(time.Minute))
	if _, err := os.Stat(work); err == nil || !slices.Contains(calls, "rm -f "+logicalContainer) {
		t.Fatalf("left behind: %v, calls %q", err, calls)
	}
	n := len(calls)
	if again.Tick(at.Add(time.Minute)); len(calls) != n {
		t.Fatal("cleans again")
	}
	if r := again.Status(at).Run; r.Status != PITRFailed || !strings.Contains(r.Error, "restarted") {
		t.Fatalf("%+v", r)
	}
}
