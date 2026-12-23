package agent

import (
	"io"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/pgcopy"
)

// TestPace plays a restore that writes much faster than the link carries it.
func TestPace(t *testing.T) {
	for _, c := range []struct {
		name         string
		link, load   float64 // MB/s
		worst        time.Duration
		held, almost bool // held most of the time, or almost never
	}{
		{"20 Mbit/s", 2.5, 60, 7 * time.Second, true, false},
		{"100 Mbit/s", 12, 80, 7 * time.Second, true, false},
		{"1 Gbit/s", 110, 60, time.Second, false, true},
	} {
		p := pace{link: c.link * (1 << 20)} // measured before
		const mb = 1 << 20
		lsn, got := 0.0, 0.0
		now := time.Unix(0, 0)
		held := false
		var worst, heldFor time.Duration
		for now.Unix() < 300 {
			p.look(migrationWAL{SyncReplica: true, LSN: int64(lsn), Sync: int64(lsn - got)}, now, held)
			held = p.hold(held)
			d := p.next(held) + 50*time.Millisecond // the question takes time as well
			now = now.Add(d)
			load := c.load
			if now.Unix()%60 < 10 {
				load = 1 // between two tables
			}
			if held {
				heldFor += d
			} else {
				lsn += load * mb * d.Seconds()
			}
			got = min(lsn, got+c.link*mb*d.Seconds())
			worst = max(worst, time.Duration((lsn-got)/(c.link*mb)*float64(time.Second)))
		}
		if worst > c.worst {
			t.Errorf("%s: a commit waits %s", c.name, worst)
		}
		if used := got / (c.link * mb * 300); c.held && used < 0.7 {
			t.Errorf("%s: only %.0f %% of the link is used", c.name, used*100)
		}
		if c.almost && heldFor > 10*time.Second {
			t.Errorf("%s: held for %s", c.name, heldFor)
		}
	}
}

func TestLargestPieceAndApart(t *testing.T) {
	post := "--\n-- Name: a a_pkey; Type: CONSTRAINT; Schema: x; Owner: -\n--\n\nALTER TABLE ONLY x.a ADD CONSTRAINT a_pkey PRIMARY KEY (id);\n\n--\n-- Name: a_i; Type: INDEX; Schema: x; Owner: -\n--\n\nCREATE INDEX a_i ON x.a USING btree (n);\n"
	table := func(name string, size int64, pieces ...pgcopy.Piece) *TableBackup {
		return &TableBackup{Table: &pgcopy.Table{Rel: pgcopy.Rel{Schema: "public", Name: name}, Size: size, Pieces: pieces}}
	}
	tables := []*TableBackup{table("a", 1000), table("noindex", 9000)}
	what, n := largestPiece(tables, []tableDDL{{post: post}, {post: ""}})
	if n != 200 || !strings.Contains(what, "public.a") {
		t.Fatalf("%q %d", what, n)
	}
	tables = append(tables, table("c", 9000, pgcopy.Piece{Kind: pgcopy.PieceRange, Compressed: true, Size: 4000}))
	tables[2].Hyper = &pgcopy.Hypertable{}
	if what, n = largestPiece(tables, []tableDDL{{post: post}, {}, {post: post}}); n != 1000 || !strings.HasPrefix(what, "compressing") {
		t.Fatalf("%q %d", what, n)
	}
	o := &op{}
	if o.apart(post) != post {
		t.Fatal("changed without a synchronous replica")
	}
	o.syncReplica = true
	if got := o.apart(post); strings.Count(got, awaitSync) != 2 || strings.ReplaceAll(got, awaitSync, "") != post {
		t.Fatal(got)
	}
}

// slowLink forwards to port, and brings back 20 Mbit/s.
func slowLink(t *testing.T, port string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", "127.0.0.1:"+port)
			if err != nil {
				_ = c.Close()
				continue
			}
			_ = up.(*net.TCPConn).SetReadBuffer(64 << 10)
			go func() { _, _ = io.Copy(up, c); _ = up.Close() }()
			go func() {
				defer c.Close()
				for b := make([]byte, 25000); ; {
					n, err := up.Read(b)
					time.Sleep(time.Duration(n) * 400 * time.Nanosecond)
					if _, werr := c.Write(b[:n]); err != nil || werr != nil {
						return
					}
				}
			}()
		}
	}()
	return strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
}

// TestLogicalLiveSlowLink: an application commits in another database while a table is
// restored, and the synchronous replica has a link of 20 Mbit/s.
func TestLogicalLiveSlowLink(t *testing.T) {
	it := startLogicalIT(t)
	it.q("postgres", "CREATE TABLE public.app (n int);")
	it.q("shop", "CREATE TABLE public.wide AS SELECT g::bigint AS id, repeat(md5(g::text), 20) AS body FROM generate_series(1, 150000) g; ALTER TABLE public.wide ADD PRIMARY KEY (id);")
	backup := it.ok(it.l.StartBackup(LogicalBackupRequest{Conn: it.conn, Level: LevelTable, Database: "shop", Tables: []pgcopy.Rel{{Schema: "public", Name: "wide"}}}, "manual"))
	whole := it.ok(it.l.StartBackup(LogicalBackupRequest{Conn: it.conn, Level: LevelDatabase, Database: "shop"}, "manual"))
	defer func(d time.Duration, n int64) { slowRestore, slowAsk = d, n }(slowRestore, slowAsk)
	slowRestore, slowAsk = 5*time.Second, 1<<20
	it.q("postgres", "ALTER SYSTEM SET synchronous_standby_names = 'slow';")
	cmd := exec.Command("docker", "exec", "-e", "PGPASSWORD=secret:pw", it.primary, "bash", "-c", "PATH=$(ls -d /usr/lib/postgresql/*/bin):$PATH; mkdir -p /tmp/recv; exec pg_receivewal -D /tmp/recv --synchronous -d 'application_name=slow host=127.0.0.1 user=postgres sslmode=require port="+slowLink(t, it.port)+"'")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	it.q("postgres", "SET synchronous_commit = local; SELECT pg_reload_conf();")
	it.q("postgres", "INSERT INTO public.app VALUES (0);")

	req := LogicalRestoreRequest{Conn: it.conn, ID: backup.ID, Mode: RestoreCopy}
	st := it.wait(it.l.StartRestore(req))
	if st.Status != PITRFailed || !strings.Contains(st.Error, "an index of public.wide") || !strings.Contains(st.Error, "MB/s") {
		t.Fatalf("not refused: %+v", st)
	}
	t.Log(st.Error)
	if n := it.q("shop", "SELECT count(*) FROM pg_namespace WHERE nspname LIKE '%restored%';"); n != "0" {
		t.Fatal("something was restored")
	}

	req.SlowOK = true
	restore := func(req LogicalRestoreRequest) {
		t.Helper()
		var mu sync.Mutex
		worst := map[string]time.Duration{}
		stop, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				case <-time.After(50 * time.Millisecond):
				}
				step := ""
				if r := it.l.Status(time.Now()).Run; r != nil {
					step = r.Step
				}
				at := time.Now()
				if _, err := it.db("postgres").Query(t.Context(), "INSERT INTO public.app VALUES (1);"); err != nil {
					t.Error(err)
				}
				mu.Lock()
				worst[step] = max(worst[step], time.Since(at))
				mu.Unlock()
			}
		}()
		at := time.Now()
		it.ok(it.l.StartRestore(req))
		close(stop)
		<-done
		t.Logf("restored in %s; the longest commit by step: %v", time.Since(at).Round(time.Second), worst)
		for step, w := range worst {
			if w > 12*time.Second {
				t.Errorf("a commit waited %s in step %q", w, step)
			}
		}
	}
	restore(req)
	if n := it.q("shop", "SELECT count(*) FROM pg_class WHERE array_to_string(reloptions, ' ') LIKE '%autovacuum%';"); n != "0" {
		t.Errorf("autovacuum stays off for %s tables", n)
	}
	restore(LogicalRestoreRequest{Conn: it.conn, ID: whole.ID, Mode: RestoreCopy, Database: "shop2", SlowOK: true})
	if n := it.q("shop2", "SELECT count(*) FROM pg_class WHERE array_to_string(reloptions, ' ') LIKE '%autovacuum%';"); n != "0" {
		t.Errorf("autovacuum stays off for %s tables", n)
	}
}
