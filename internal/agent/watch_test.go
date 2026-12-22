package agent

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/render"
)

func TestWatch(t *testing.T) {
	root, err := ca.New("test")
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := root.Issue(ca.Request{CommonName: "registry.pgforge.local", DNSNames: []string{"registry.pgforge.local"}, Usage: ca.Server})
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	var code atomic.Int32
	code.Store(200)
	ctrl := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(code.Load()))
		if code.Load() == 503 {
			_, _ = io.WriteString(w, `{"ok":false,"down":["vmalert"]}`)
		}
	}))
	ctrl.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	ctrl.StartTLS()
	defer ctrl.Close()

	hooks := make(chan map[string]any, 10)
	var hookCode atomic.Int32
	hookCode.Store(200)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c := int(hookCode.Load()); c != 200 {
			w.WriteHeader(c)
			return
		}
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		hooks <- m
	}))
	defer hook.Close()
	mails := smtpServer(t)

	dir := t.TempDir()
	job := func(j render.WatchJob) {
		b, _ := json.Marshal(j)
		writeFile(t, filepath.Join(dir, render.WatchJobPath), string(b))
	}
	full := render.WatchJob{Cluster: "main", Node: "lb-a", Controller: ctrl.Listener.Addr().String(), Runbooks: "https://ctl/runbooks",
		WebhookURL: hook.URL, SMTPSmarthost: mails.addr, SMTPFrom: "PGForge <pg@example.com>", EmailTo: []string{"a@example.com", "b@example.com"}}
	job(full)

	now := time.Unix(1_800_000_000, 0)
	w := &Watch{Root: dir, Roots: root.Pool(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)), now: func() time.Time { return now }}
	ctx := context.Background()
	step := func(d time.Duration) { now = now.Add(d); w.tick(ctx) }
	quiet := func(when string) {
		t.Helper()
		select {
		case m := <-hooks:
			t.Fatalf("%s: unexpected message %v", when, m)
		case m := <-mails.got:
			t.Fatalf("%s: unexpected mail %s", when, m)
		default:
		}
	}
	expect := func(when, status, text string) {
		t.Helper()
		select {
		case m := <-hooks:
			a := m["alerts"].([]any)[0].(map[string]any)
			if m["status"] != status || !strings.Contains(a["annotations"].(map[string]any)["summary"].(string), text) || a["labels"].(map[string]any)["cluster"] != "main" {
				t.Fatalf("%s: %v", when, m)
			}
		default:
			t.Fatalf("%s: no webhook", when)
		}
		select {
		case m := <-mails.got:
			if !strings.Contains(m, "["+strings.ToUpper(status)+"] ControllerUnreachable (main)") || !strings.Contains(m, text) || !strings.Contains(m, "RCPT TO:<b@example.com>") {
				t.Fatalf("%s: mail %s", when, m)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: no mail", when)
		}
	}

	step(0)
	quiet("healthy")
	code.Store(503)
	step(time.Minute)
	step(4 * time.Minute)
	quiet("down for 4 minutes")
	step(time.Minute)
	expect("down for 5 minutes", "firing", "vmalert")
	step(30 * time.Minute)
	quiet("already told")
	step(31 * time.Minute)
	expect("an hour later", "firing", "vmalert")
	code.Store(200)
	step(time.Minute)
	expect("back", "resolved", "answer again")
	step(time.Minute)
	quiet("healthy again")

	// A short outage is nobody's business.
	code.Store(500)
	step(time.Minute)
	code.Store(200)
	step(time.Minute)
	quiet("short outage")

	// A receiver that refuses gets the message at the next check.
	job(render.WatchJob{Cluster: "main", Node: "lb-a", Controller: full.Controller, WebhookURL: hook.URL})
	code.Store(500)
	hookCode.Store(500)
	step(time.Minute)
	step(6 * time.Minute)
	quiet("receiver down")
	hookCode.Store(200)
	step(time.Minute)
	if m := <-hooks; m["status"] != "firing" {
		t.Fatal(m)
	}

	// A server with somebody else's certificate is not the controller.
	other, _ := ca.New("other")
	if err := (&Watch{Roots: other.Pool()}).check(ctx, full.Controller); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("foreign certificate: %v", err)
	}
	// Nothing listens.
	dead, _ := net.Listen("tcp", "127.0.0.1:0")
	dead.Close()
	if err := w.check(ctx, dead.Addr().String()); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("dead controller: %v", err)
	}
	// An empty job ends the watch.
	writeFile(t, filepath.Join(dir, render.WatchJobPath), "{}\n")
	step(2 * time.Hour)
	quiet("not a watcher")
	if w.reported || !w.since.IsZero() {
		t.Fatal("state kept")
	}
}

type fakeSMTP struct {
	addr string
	got  chan string
}

func smtpServer(t *testing.T) *fakeSMTP {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	f := &fakeSMTP{addr: l.Addr().String(), got: make(chan string, 10)}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				say := func(s string) { _, _ = io.WriteString(c, s+"\r\n") }
				say("220 test")
				var all strings.Builder
				sc, data := bufio.NewScanner(c), false
				for sc.Scan() {
					line := sc.Text()
					all.WriteString(line + "\n")
					switch {
					case data && line == ".":
						data = false
						say("250 ok")
						f.got <- all.String()
					case data:
					case line == "DATA":
						data = true
						say("354 go")
					case line == "QUIT":
						say("221 bye")
						return
					default:
						say("250 ok")
					}
				}
			}()
		}
	}()
	return f
}
