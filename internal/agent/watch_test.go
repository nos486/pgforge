package agent

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/md5" //nolint:gosec // CRAM-MD5
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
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

// TestWatchLogin sends through a mail server that wants STARTTLS and a login,
// and through a messenger bot.
func TestWatchLogin(t *testing.T) {
	root, _ := ca.New("test")
	leaf, err := root.Issue(ca.Request{CommonName: "mail", DNSNames: []string{"mail"}, Usage: ca.Server})
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, render.WatchSMTPPasswordPath), "s3cret\n")
	writeFile(t, filepath.Join(dir, render.WatchTelegramTokenPath), "12:abc")
	w := &Watch{Root: dir, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	now := time.Now()

	for _, mech := range []string{"PLAIN", "LOGIN", "CRAM-MD5"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan string, 1)
		go func() {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			got <- secureSMTP(c, pair, mech)
		}()
		j := render.WatchJob{Cluster: "main", Node: "lb-a", SMTPSmarthost: l.Addr().String(), SMTPFrom: "pg@example.com", EmailTo: []string{"a@example.com"},
			SMTPUsername: "pg", SMTPTLS: "skip-verify"}
		if err := w.send(t.Context(), j, true, "gone", now, now); err != nil {
			t.Fatalf("%s: %v", mech, err)
		}
		if m := <-got; !strings.Contains(m, "[FIRING] ControllerUnreachable (main)") || !strings.Contains(m, "login ok") {
			t.Fatalf("%s: %s", mech, m)
		}
		l.Close()
	}

	// The certificate is checked unless the operator said otherwise.
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	defer l.Close()
	go func() {
		if c, err := l.Accept(); err == nil {
			defer c.Close()
			_ = secureSMTP(c, pair, "PLAIN")
		}
	}()
	err = w.send(t.Context(), render.WatchJob{SMTPSmarthost: l.Addr().String(), SMTPFrom: "pg@example.com", EmailTo: []string{"a@example.com"}, SMTPUsername: "pg", SMTPTLS: "verify"}, true, "gone", now, now)
	if err == nil || !strings.Contains(err.Error(), "STARTTLS") {
		t.Fatalf("unknown certificate: %v", err)
	}

	var body map[string]any
	var path string
	status := http.StatusOK
	bot := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&body)
		rw.WriteHeader(status)
	}))
	j := render.WatchJob{Cluster: "main", Node: "lb-a", Runbooks: "https://ctl/runbooks", TelegramChat: -100, TelegramAPI: bot.URL + "/"}
	if err := w.send(t.Context(), j, false, "back", now, now); err != nil {
		t.Fatal(err)
	}
	if path != "/bot12:abc/sendMessage" || body["chat_id"] != float64(-100) || !strings.HasPrefix(body["text"].(string), "[RESOLVED] ControllerUnreachable (main)\nback") {
		t.Fatalf("%s %v", path, body)
	}
	status = http.StatusForbidden
	if err := w.send(t.Context(), j, true, "x", now, now); err == nil {
		t.Fatal("a refusing bot counts as delivered")
	}
	bot.Close()
	if err := w.send(t.Context(), j, true, "x", now, now); err == nil || strings.Contains(err.Error(), "abc") {
		t.Fatalf("want an error without the token: %v", err)
	}
}

// secureSMTP serves one mail: STARTTLS, login with mech, message.
func secureSMTP(c net.Conn, pair tls.Certificate, mech string) string {
	var all strings.Builder
	r := bufio.NewReader(c)
	say := func(s string) { _, _ = io.WriteString(c, s+"\r\n") }
	line := func() string { s, _ := r.ReadString('\n'); return strings.TrimSpace(s) }
	plain := func(s string) string { b, _ := base64.StdEncoding.DecodeString(s); return string(b) }
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	secure := false
	say("220 mail")
	for {
		l := line()
		verb, arg, _ := strings.Cut(l, " ")
		switch verb {
		case "EHLO":
			if secure {
				say("250-mail\r\n250 AUTH " + mech)
			} else {
				say("250-mail\r\n250 STARTTLS")
			}
		case "STARTTLS":
			say("220 go")
			tc := tls.Server(c, &tls.Config{Certificates: []tls.Certificate{pair}})
			if tc.Handshake() != nil {
				return "no TLS"
			}
			c, r, secure = tc, bufio.NewReader(tc), true
		case "AUTH":
			ok := false
			switch _, ir, _ := strings.Cut(arg, " "); mech {
			case "PLAIN":
				ok = plain(ir) == "\x00pg\x00s3cret"
			case "LOGIN":
				say("334 " + b64("Username:"))
				user := plain(line())
				say("334 " + b64("Password:"))
				ok = user == "pg" && plain(line()) == "s3cret"
			case "CRAM-MD5":
				say("334 " + b64("<1@mail>"))
				h := hmac.New(md5.New, []byte("s3cret"))
				h.Write([]byte("<1@mail>"))
				ok = plain(line()) == fmt.Sprintf("pg %x", h.Sum(nil))
			}
			if !ok || !secure {
				say("535 no")
				continue
			}
			all.WriteString("login ok\n")
			say("235 ok")
		case "DATA":
			say("354 go")
			for l := line(); l != "."; l = line() {
				all.WriteString(l + "\n")
			}
			say("250 ok")
		case "QUIT", "":
			say("221 bye")
			return all.String()
		default:
			say("250 ok")
		}
	}
}

// The controller says what does not work, a test message goes every way, and
// the check of the receivers sends nothing.
func TestWatchProbeAndTest(t *testing.T) {
	var gets, posts atomic.Int32
	var token atomic.Value
	token.Store("good")
	bot := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/bot"+token.Load().(string)+"/") {
			w.WriteHeader(401)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/getMe") {
			gets.Add(1)
		} else {
			posts.Add(1)
		}
	}))
	defer bot.Close()
	var statuses []string
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(405) // still an answer
			return
		}
		b, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(b), `"alertname":"TestAlert"`) || strings.Contains(string(b), "runbook") {
			t.Errorf("webhook %s", b)
		}
		var m struct{ Status string }
		_ = json.Unmarshal(b, &m)
		statuses = append(statuses, m.Status)
	}))
	defer hook.Close()

	dir := t.TempDir()
	w := &Watch{Root: dir, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	metrics := func() string {
		var b strings.Builder
		w.WriteMetrics(&b)
		return b.String()
	}
	now := time.Now()
	w.probe(t.Context(), now)
	if _, err := w.Test(t.Context()); err == nil || metrics() != "" {
		t.Fatalf("a server without a job: %v %s", err, metrics())
	}
	j := render.WatchJob{Cluster: "main", Node: "lb-a", Controller: "10.0.0.1:5000", Runbooks: "https://ctl/runbooks", WebhookURL: hook.URL, TelegramChat: 5, TelegramAPI: bot.URL}
	put := func() {
		b, _ := json.Marshal(j)
		writeFile(t, filepath.Join(dir, render.WatchJobPath), string(b))
	}
	put()
	writeFile(t, filepath.Join(dir, render.WatchTelegramTokenPath), "good\n")
	w.probe(t.Context(), now) // a new job is checked at once
	if m := metrics(); !strings.Contains(m, `{channel="webhook"} 1`) || !strings.Contains(m, `{channel="messenger bot"} 1`) || posts.Load() != 0 || len(statuses) != 0 {
		t.Fatalf("%s, %d messages", m, posts.Load())
	}
	w.probe(t.Context(), now.Add(30*time.Minute))
	if gets.Load() != 1 {
		t.Fatal("checked again within the hour")
	}
	got, err := w.Test(t.Context())
	if err != nil || len(got) != 2 || got[0].Error != "" || got[1].Error != "" || posts.Load() != 1 || strings.Join(statuses, " ") != "firing resolved" {
		t.Fatalf("%v %v %v", got, err, statuses)
	}

	// Nothing works: checked every five minutes, and no secret in the reason.
	hook.Close()
	token.Store("other")
	w.probe(t.Context(), now.Add(time.Hour))
	if m := metrics(); strings.Contains(m, "} 1") {
		t.Fatal(m)
	}
	if got, _ := w.Test(t.Context()); got[0].Error == "" || got[1].Error == "" || strings.Contains(got[0].Error+got[1].Error, "good") {
		t.Fatal(got)
	}
	token.Store("good")
	w.probe(t.Context(), now.Add(time.Hour+6*time.Minute))
	if m := metrics(); !strings.Contains(m, `{channel="messenger bot"} 1`) {
		t.Fatal(m)
	}
}

func TestWatchTellsProblems(t *testing.T) {
	root, _ := ca.New("test")
	ctrl := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(503)
		_, _ = io.WriteString(w, `{"down":["victoriametrics"],"problems":["VictoriaMetrics has stored no metrics"]}`)
	}))
	defer ctrl.Close()
	pool := root.Pool()
	pool.AddCert(ctrl.Certificate())
	err := (&Watch{Roots: pool}).check(t.Context(), ctrl.Listener.Addr().String())
	if err == nil || !strings.HasPrefix(err.Error(), "VictoriaMetrics has stored no metrics (controller ") {
		t.Fatal(err)
	}
}
