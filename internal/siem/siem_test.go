package siem

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/store"
)

func newStore(t *testing.T, n int) *store.Store {
	t.Helper()
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	addEntries(t, st, n, 0)
	return st
}

func addEntries(t *testing.T, st *store.Store, n, from int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := st.Audit(context.Background(), "alice", "config.apply", "main", fmt.Sprintf("n=%d", from+i)); err != nil {
			t.Fatal(err)
		}
	}
}

func readLines(t *testing.T, path string) []Record {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []Record
	for _, l := range strings.Split(strings.TrimRight(string(b), "\n"), "\n") {
		var r Record
		if json.Unmarshal([]byte(l), &r) == nil {
			out = append(out, r)
		}
	}
	return out
}

func checkOrder(t *testing.T, recs []Record, n int) {
	t.Helper()
	if len(recs) != n {
		t.Fatalf("got %d records, want %d", len(recs), n)
	}
	prev := ""
	for i, r := range recs {
		if r.ID != int64(i+1) || r.Chain != "ok" || !r.Valid(prev) || r.Source != "pgforge" {
			t.Fatalf("record %d: %+v", i, r)
		}
		prev = r.Hash
	}
}

func drain(t *testing.T, sh *Shipper, k Sink) {
	t.Helper()
	for {
		more, err := sh.ShipOnce(context.Background(), k)
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			return
		}
	}
}

func TestFileSinkOrderAndResume(t *testing.T) {
	st := newStore(t, 450)
	path := filepath.Join(t.TempDir(), "sub", "audit.jsonl")
	f := &File{Path: path}
	sh := &Shipper{Store: st, Sinks: []Sink{f}, Batch: 200}
	drain(t, sh, f)
	checkOrder(t, readLines(t, path), 450)
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o640 {
		t.Fatalf("mode %v", fi.Mode())
	}
	if id, _, _ := st.AuditCursor(context.Background(), CursorKey(f)); id != 450 {
		t.Fatal(id)
	}

	// Crash after the write, before the cursor moved: no duplicates.
	if err := st.SetAuditCursor(context.Background(), CursorKey(f), 100, "x"); err != nil {
		t.Fatal(err)
	}
	addEntries(t, st, 5, 450)
	drain(t, sh, f)
	checkOrder(t, readLines(t, path), 455)

	// Crash in the middle of a line: the next record starts a new line.
	fh, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	fh.WriteString(`{"id":456,"ts":"2`)
	fh.Close()
	addEntries(t, st, 2, 455)
	drain(t, sh, f)
	checkOrder(t, readLines(t, path), 457)

	sts := sh.Status(context.Background())
	if len(sts) != 1 || sts[0].LastID != 457 || sts[0].Lag != 0 || sts[0].Target != path {
		t.Fatalf("%+v", sts)
	}
}

// tampered changes the actor of one entry as it is read.
type tampered struct {
	*store.Store
	id int64
}

func (t tampered) AuditAfter(ctx context.Context, after int64, limit int) ([]store.AuditEntry, error) {
	l, err := t.Store.AuditAfter(ctx, after, limit)
	for i := range l {
		if l[i].ID == t.id {
			l[i].Actor = "mallory"
		}
	}
	return l, err
}

func TestBrokenChainIsShippedMarked(t *testing.T) {
	st := newStore(t, 5)
	path := filepath.Join(t.TempDir(), "a.jsonl")
	f := &File{Path: path}
	sh := &Shipper{Store: tampered{st, 3}, Sinks: []Sink{f}}
	drain(t, sh, f)
	recs := readLines(t, path)
	if len(recs) != 5 {
		t.Fatal(len(recs))
	}
	for _, r := range recs {
		want := "ok"
		if r.ID == 3 {
			want = "broken"
		}
		if r.Chain != want {
			t.Fatalf("entry %d chain %s", r.ID, r.Chain)
		}
	}
	if s := sh.Status(context.Background()); s[0].ChainBrokenAt != 3 {
		t.Fatalf("%+v", s)
	}
}

var rfc5424 = regexp.MustCompile(`^<(\d+)>1 (\S+) (\S+) (\S+) (\d+) audit \[audit@32473 id="(\d+)" actor="((?:[^"\\]|\\.)*)" action="([^"]*)" target="((?:[^"\\]|\\.)*)" hash="([0-9a-f]{64})" prev="([0-9a-f]*)" chain="(ok|broken)"( truncated="1")?\] \x{FEFF}(\{.*\})$`)

// streamServer accepts one connection at a time and collects octet-counted frames.
type streamServer struct {
	ln   net.Listener
	mu   sync.Mutex
	msgs []string
}

func (s *streamServer) serve() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			br := bufio.NewReader(c)
			for {
				ls, err := br.ReadString(' ')
				if err != nil {
					return
				}
				n, err := strconv.Atoi(strings.TrimSpace(ls))
				if err != nil {
					return
				}
				b := make([]byte, n)
				if _, err := io.ReadFull(br, b); err != nil {
					return
				}
				s.mu.Lock()
				s.msgs = append(s.msgs, string(b))
				s.mu.Unlock()
			}
		}()
	}
}

func (s *streamServer) wait(t *testing.T, n int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		got := append([]string(nil), s.msgs...)
		s.mu.Unlock()
		if len(got) >= n {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %d messages", n)
	return nil
}

func parseMsgs(t *testing.T, msgs []string) []Record {
	t.Helper()
	var out []Record
	for _, m := range msgs {
		g := rfc5424.FindStringSubmatch(m)
		if g == nil {
			t.Fatalf("not RFC 5424: %q", m)
		}
		if g[1] != "85" { // authpriv.notice
			t.Fatalf("pri %s", g[1])
		}
		if _, err := time.Parse("2006-01-02T15:04:05.000000Z07:00", g[2]); err != nil {
			t.Fatal(err)
		}
		var r Record
		if err := json.Unmarshal([]byte(g[14]), &r); err != nil {
			t.Fatal(err)
		}
		if strconv.FormatInt(r.ID, 10) != g[6] || r.Hash != g[10] || r.PrevHash != g[11] {
			t.Fatalf("structured data differs from the body: %q", m)
		}
		out = append(out, r)
	}
	return out
}

func TestSyslogTCP(t *testing.T) {
	st := newStore(t, 250)
	if err := st.Audit(context.Background(), `ev"il]\`, "x", `a]b"c`, "d"); err != nil {
		t.Fatal(err)
	}
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	srv := &streamServer{ln: ln}
	go srv.serve()
	defer ln.Close()
	sl, err := NewSyslog(SyslogConfig{URL: "tcp://" + ln.Addr().String(), Hostname: "ctl 1"})
	if err != nil {
		t.Fatal(err)
	}
	sh := &Shipper{Store: st, Sinks: []Sink{sl}}
	drain(t, sh, sl)
	recs := parseMsgs(t, srv.wait(t, 251))
	checkOrder(t, recs[:250], 250)
	if recs[250].Actor != `ev"il]\` || !strings.Contains(srv.msgs[250], `actor="ev\"il\]\\"`) {
		t.Fatalf("escaping: %q", srv.msgs[250])
	}
	if !strings.Contains(srv.msgs[0], " ctl1 pgforge ") {
		t.Fatalf("header: %q", srv.msgs[0])
	}
}

func TestSyslogTLSRetriesAfterFailure(t *testing.T) {
	dir := t.TempDir()
	root, _ := ca.New("ca")
	srvLeaf, _ := root.Issue(ca.Request{CommonName: "siem", IPs: []string{"127.0.0.1"}, Usage: ca.Server})
	cli, _ := root.Issue(ca.Request{CommonName: "pgforge", Usage: ca.Client})
	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if err := root.Save(filepath.Join(dir, "ca")); err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "ca", "ca.crt")
	if _, err := os.Stat(caFile); err != nil {
		t.Fatal(err)
	}
	sc, _ := tls.X509KeyPair(srvLeaf.CertPEM, srvLeaf.KeyPEM)

	// Reserve a port, then close it so the first attempt fails.
	tmp, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := tmp.Addr().String()
	tmp.Close()

	st := newStore(t, 20)
	sl, err := NewSyslog(SyslogConfig{URL: "tls://" + addr, CAFile: caFile,
		CertFile: write("c.crt", cli.CertPEM), KeyFile: write("c.key", cli.KeyPEM), Facility: "local3"})
	if err != nil {
		t.Fatal(err)
	}
	sh := &Shipper{Store: st, Sinks: []Sink{sl}}
	if _, err := sh.ShipOnce(context.Background(), sl); err == nil {
		t.Fatal("expected a connection error")
	}
	s := sh.Status(context.Background())[0]
	if s.Failures != 1 || s.LastError == "" || s.LastID != 0 || s.Lag != 20 {
		t.Fatalf("%+v", s)
	}

	ln, err := tls.Listen("tcp", addr, &tls.Config{Certificates: []tls.Certificate{sc}, ClientCAs: root.Pool(),
		ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Skip("port taken again:", err)
	}
	defer ln.Close()
	srv := &streamServer{ln: ln}
	go srv.serve()
	_ = sl.Close()
	drain(t, sh, sl)
	msgs := srv.wait(t, 20)
	if !strings.HasPrefix(msgs[0], "<157>1 ") { // local3.notice
		t.Fatalf("%q", msgs[0][:10])
	}
	checkOrder(t, parseMsgs2(t, msgs), 20)
	s = sh.Status(context.Background())[0]
	if s.Failures != 0 || s.LastID != 20 || s.Lag != 0 || s.Shipped != 20 {
		t.Fatalf("%+v", s)
	}
}

// parseMsgs2 parses messages of any facility.
func parseMsgs2(t *testing.T, msgs []string) []Record {
	t.Helper()
	fixed := make([]string, len(msgs))
	for i, m := range msgs {
		fixed[i] = "<85>" + m[strings.IndexByte(m, '>')+1:]
	}
	return parseMsgs(t, fixed)
}

func TestSyslogUDPTruncates(t *testing.T) {
	st := newStore(t, 3)
	if err := st.Audit(context.Background(), "bob", "objects.sync", "main", strings.Repeat("é", 6000)); err != nil {
		t.Fatal(err)
	}
	pc, _ := net.ListenPacket("udp", "127.0.0.1:0")
	defer pc.Close()
	sl, err := NewSyslog(SyslogConfig{URL: "udp://" + pc.LocalAddr().String(), MaxUDP: 2048})
	if err != nil {
		t.Fatal(err)
	}
	sh := &Shipper{Store: st, Sinks: []Sink{sl}}
	drain(t, sh, sl)
	var msgs []string
	buf := make([]byte, 65536)
	for len(msgs) < 4 {
		_ = pc.SetReadDeadline(time.Now().Add(3 * time.Second))
		n, _, err := pc.ReadFrom(buf)
		if err != nil {
			t.Fatal(err)
		}
		msgs = append(msgs, string(buf[:n]))
	}
	recs := parseMsgs(t, msgs)
	checkOrder(t, recs[:3], 3)
	if len(msgs[3]) > 2048 || !strings.Contains(msgs[3], `truncated="1"`) || !strings.HasSuffix(recs[3].Detail, "...[truncated]") {
		t.Fatalf("len %d: %q", len(msgs[3]), msgs[3][:200])
	}
}

func TestSyslogConfigErrors(t *testing.T) {
	for _, c := range []SyslogConfig{
		{URL: "http://x"},
		{URL: "tcp://"},
		{URL: "udp://h", Facility: "nope"},
		{URL: "udp://h", CAFile: "/x"},
		{URL: "tls://h", CAFile: "/does/not/exist"},
	} {
		if _, err := NewSyslog(c); err == nil {
			t.Fatalf("%+v accepted", c)
		}
	}
	s, err := NewSyslog(SyslogConfig{URL: "tcp+tls://siem.example"})
	if err != nil || s.Target() != "tls://siem.example:6514" {
		t.Fatal(s, err)
	}
}

func TestRunShipsNewEntries(t *testing.T) {
	st := newStore(t, 3)
	path := filepath.Join(t.TempDir(), "a.jsonl")
	f := &File{Path: path}
	sh := &Shipper{Store: st, Sinks: []Sink{f}, Interval: time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { sh.Run(ctx); close(done) }()
	waitFor := func(n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if b, _ := os.ReadFile(path); strings.Count(string(b), "\n") == n {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("file never reached %d lines", n)
	}
	waitFor(3)
	addEntries(t, st, 2, 3)
	sh.Notify() // without it the next poll is an hour away
	waitFor(5)
	cancel()
	<-done
	checkOrder(t, readLines(t, path), 5)

	var nilShipper *Shipper
	nilShipper.Run(context.Background())
	nilShipper.Notify()
	if nilShipper.Enabled() || nilShipper.Status(context.Background()) != nil {
		t.Fatal("nil shipper")
	}
}

func TestSyslogResendsWhenReceiverDropsConnection(t *testing.T) {
	st := newStore(t, 3)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	var mu sync.Mutex
	var got []string
	conns := 0
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns++
			first := conns == 1
			mu.Unlock()
			go func() {
				defer c.Close()
				br := bufio.NewReader(c)
				for {
					ls, err := br.ReadString(' ')
					if err != nil {
						return
					}
					n, _ := strconv.Atoi(strings.TrimSpace(ls))
					b := make([]byte, n)
					if _, err := io.ReadFull(br, b); err != nil {
						return
					}
					mu.Lock()
					got = append(got, string(b))
					k := len(got)
					mu.Unlock()
					if first && k == 3 {
						return // the receiver restarts after the first batch
					}
				}
			}()
		}
	}()
	sl, _ := NewSyslog(SyslogConfig{URL: "tcp://" + ln.Addr().String()})
	sh := &Shipper{Store: st, Sinks: []Sink{sl}}
	ship := func() {
		for i := 0; i < 50; i++ {
			if _, err := sh.ShipOnce(context.Background(), sl); err != nil {
				_ = sl.Close() // what Run does before retrying
			}
			if s := sh.Status(context.Background())[0]; s.Lag == 0 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("never caught up")
	}
	ship()
	time.Sleep(50 * time.Millisecond)
	addEntries(t, st, 2, 3)
	ship()
	mu.Lock()
	defer mu.Unlock()
	seen := map[string]bool{}
	for _, m := range got {
		seen[rfc5424.FindStringSubmatch(m)[6]] = true
	}
	for i := 1; i <= 5; i++ {
		if !seen[strconv.Itoa(i)] {
			t.Fatalf("entry %d lost; got %d messages over %d connections", i, len(got), conns)
		}
	}
}
