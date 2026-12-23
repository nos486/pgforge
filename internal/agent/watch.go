package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/mail"
	"net/smtp"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

// Watch reports a lost controller. Metrics, alert rules and notifications
// all live there, so silence from it would look like a healthy cluster.
type Watch struct {
	Root  string
	Roots *x509.CertPool // internal CA
	Log   *slog.Logger

	Every  time.Duration // default 30s
	After  time.Duration // how long the controller must be gone, default 5m
	Repeat time.Duration // default 1h

	now func() time.Time

	since    time.Time // first failed check in a row
	sent     time.Time // last message about it
	reported bool      // somebody was told, so the return is told as well

	mu       sync.Mutex
	probed   time.Time       // last check of the receivers
	probedAs string          // the job of that check
	ways     []WatchDelivery // its result
}

// WatchDelivery is one way from this server to the people: webhook, bot or
// mail, and why it does not work.
type WatchDelivery struct {
	Channel string `json:"channel"`
	Error   string `json:"error,omitempty"`
}

// Loop checks the controller until ctx ends. The job file is read every
// time, so an Apply that moves the watch needs no restart.
func (w *Watch) Loop(ctx context.Context) {
	if w.Every == 0 {
		w.Every = 30 * time.Second
	}
	t := time.NewTicker(w.Every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.tick(ctx)
			w.probe(ctx, time.Now())
		}
	}
}

func (w *Watch) tick(ctx context.Context) {
	b, err := os.ReadFile(filepath.Join(w.Root, render.WatchJobPath))
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			w.Log.Warn("controller watch", "err", err)
		}
		w.since, w.reported = time.Time{}, false
		return
	}
	var j render.WatchJob
	if err := json.Unmarshal(b, &j); err != nil {
		w.Log.Warn("controller watch", "err", err)
		return
	}
	if j.Controller == "" {
		w.since, w.reported = time.Time{}, false
		return // this server does not watch
	}
	now := time.Now
	if w.now != nil {
		now = w.now
	}
	after, repeat := w.After, w.Repeat
	if after == 0 {
		after = 5 * time.Minute
	}
	if repeat == 0 {
		repeat = time.Hour
	}
	err = w.check(ctx, j.Controller)
	t := now()
	if err == nil {
		if w.reported {
			if serr := w.send(ctx, j, false, "The controller and its monitoring answer again", w.since, t); serr != nil {
				w.Log.Error("controller watch: message not delivered", "err", serr)
				return // tell it at the next check
			}
		}
		w.since, w.reported = time.Time{}, false
		return
	}
	if w.since.IsZero() {
		w.since = t
		w.Log.Warn("the controller does not answer", "err", err)
	}
	if t.Sub(w.since) < after || (w.reported && t.Sub(w.sent) < repeat) {
		return
	}
	msg := fmt.Sprintf("No alerts can be sent for %s: %v", j.Cluster, err)
	if serr := w.send(ctx, j, true, msg, w.since, t); serr != nil {
		w.Log.Error("controller watch: message not delivered", "err", serr)
		return
	}
	w.sent, w.reported = t, true
}

// check asks the registry gateway for the health of the controller and the
// monitoring services next to it.
func (w *Watch) check(ctx context.Context, addr string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/healthz", nil)
	if err != nil {
		return err
	}
	tr := &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS12,
		// The gateway's certificate names the registry and not this address:
		// the chain is checked against the internal CA, the name is not.
		InsecureSkipVerify: true, //nolint:gosec // verified in VerifyConnection
		VerifyConnection: func(cs tls.ConnectionState) error {
			_, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: w.Roots})
			return err
		},
	}}
	res, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		return fmt.Errorf("the controller %s does not answer (%w)", addr, errors.Unwrap(err))
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusOK {
		return nil
	}
	var h struct {
		Down     []string `json:"down"`
		Problems []string `json:"problems"`
	}
	_ = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&h)
	if len(h.Problems) > 0 {
		return fmt.Errorf("%s (controller %s)", strings.Join(h.Problems, "; "), addr)
	}
	if len(h.Down) > 0 {
		return fmt.Errorf("%s on the controller %s: down", strings.Join(h.Down, ", "), addr)
	}
	return fmt.Errorf("the controller %s answers %s", addr, res.Status)
}

const (
	watchAlert     = "ControllerUnreachable"
	watchTestAlert = "TestAlert"
)

// watchMsg is one message to the receivers.
type watchMsg struct {
	alert, severity, text string
	firing                bool
	since, now            time.Time
}

// send delivers through every channel of the cluster; it fails only if none
// of them took the message.
func (w *Watch) send(ctx context.Context, j render.WatchJob, firing bool, msg string, since, now time.Time) error {
	var errs []error
	ok := false
	for _, d := range w.deliver(ctx, j, watchMsg{alert: watchAlert, severity: "critical", text: msg, firing: firing, since: since, now: now}) {
		if d.Error == "" {
			ok = true
			continue
		}
		errs = append(errs, fmt.Errorf("%s: %s", d.Channel, d.Error))
	}
	if ok {
		for _, err := range errs {
			w.Log.Warn("controller watch: one channel failed", "err", err)
		}
		return nil
	}
	return errors.Join(errs...)
}

func (w *Watch) deliver(ctx context.Context, j render.WatchJob, m watchMsg) []WatchDelivery {
	return w.each(ctx, j,
		func(ctx context.Context) error { return watchWebhook(ctx, j, m) },
		func(ctx context.Context) error { return w.telegram(ctx, j, m) },
		func(ctx context.Context) error { return w.mail(ctx, j, m) })
}

// each runs the function of every channel that the job has, at the same time,
// so that one that hangs takes no time from the others.
func (w *Watch) each(ctx context.Context, j render.WatchJob, webhook, bot, mail func(context.Context) error) []WatchDelivery {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var out []WatchDelivery
	var fns []func(context.Context) error
	add := func(on bool, name string, f func(context.Context) error) {
		if on {
			out, fns = append(out, WatchDelivery{Channel: name}), append(fns, f)
		}
	}
	add(j.WebhookURL != "", "webhook", webhook)
	add(j.TelegramChat != 0, "messenger bot", bot)
	add(len(j.EmailTo) > 0, "mail", mail)
	var wg sync.WaitGroup
	for i, f := range fns {
		wg.Go(func() {
			if err := f(ctx); err != nil {
				out[i].Error = err.Error()
			}
		})
	}
	wg.Wait()
	return out
}

// job reads what this server watches; false if it does not watch.
func (w *Watch) job() (render.WatchJob, string, bool) {
	var j render.WatchJob
	b, err := os.ReadFile(filepath.Join(w.Root, render.WatchJobPath))
	if err != nil || json.Unmarshal(b, &j) != nil || j.Controller == "" {
		return j, "", false
	}
	return j, string(b), true
}

// Test sends a harmless message from this server through every channel.
func (w *Watch) Test(ctx context.Context) ([]WatchDelivery, error) {
	j, _, ok := w.job()
	if !ok {
		return nil, errors.New("this server does not watch the alerting yet: save the alert settings or run Apply")
	}
	now := time.Now()
	m := watchMsg{alert: watchTestAlert, severity: "info", firing: true, since: now, now: now,
		text: fmt.Sprintf("Test from %s, which tells you when the alerting of cluster %s itself stops. Nothing is wrong.", j.Node, j.Cluster)}
	out := w.deliver(ctx, j, m)
	if j.WebhookURL != "" && out[0].Error == "" {
		// A receiver that keeps open alerts closes this one again.
		m.firing = false
		if err := watchWebhook(ctx, j, m); err != nil {
			out[0].Error = err.Error()
		}
	}
	return out, nil
}

// probe looks, without sending anything, whether this server reaches the
// receivers: every hour, and every five minutes while none answers. Without
// it a missing route would show only when the controller is gone.
func (w *Watch) probe(ctx context.Context, now time.Time) {
	j, raw, ok := w.job()
	w.mu.Lock()
	again := time.Hour
	if len(w.ways) > 0 && !anyWay(w.ways) {
		again = 5 * time.Minute
	}
	due := raw != w.probedAs || now.Sub(w.probed) >= again || now.Before(w.probed)
	w.mu.Unlock()
	if ok && !due {
		return
	}
	var ways []WatchDelivery
	if ok {
		ways = w.each(ctx, j,
			func(ctx context.Context) error { return reach(ctx, http.MethodHead, j.WebhookURL, false) },
			func(ctx context.Context) error {
				token, err := w.secret(render.WatchTelegramTokenPath)
				if err != nil {
					return err
				}
				return reach(ctx, http.MethodGet, botAPI(j)+"/bot"+token+"/getMe", true)
			},
			func(ctx context.Context) error {
				c, err := w.mailLogin(ctx, j)
				if err != nil {
					return err
				}
				defer c.Close()
				return c.Quit()
			})
		for _, d := range ways {
			if d.Error != "" {
				w.Log.Warn("controller watch: a receiver is not reachable from this server", "channel", d.Channel, "err", d.Error)
			}
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.probed, w.probedAs, w.ways = now, raw, ways
}

func anyWay(l []WatchDelivery) bool {
	for _, d := range l {
		if d.Error == "" {
			return true
		}
	}
	return false
}

// reach asks an address. A webhook may refuse the method, so any answer of it
// counts.
func reach(ctx context.Context, method, url string, wantOK bool) error {
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return errors.New("the address is not usable") // the error repeats it, and it may hold a token
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return errors.Unwrap(err)
	}
	defer res.Body.Close()
	if wantOK && res.StatusCode/100 != 2 {
		return errors.New(res.Status)
	}
	return nil
}

// WriteMetrics writes which receivers this server reaches; nothing on a
// server that does not watch.
func (w *Watch) WriteMetrics(out io.Writer) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.ways) == 0 {
		return
	}
	fmt.Fprint(out, "# HELP pgforge_alert_watch_receiver_ok 1 if this server, which reports a lost controller, reaches the alert receiver.\n# TYPE pgforge_alert_watch_receiver_ok gauge\n")
	for _, d := range w.ways {
		ok := 0
		if d.Error == "" {
			ok = 1
		}
		fmt.Fprintf(out, "pgforge_alert_watch_receiver_ok{channel=%q} %d\n", d.Channel, ok)
	}
}

// watchWebhook posts the same JSON as Alertmanager, so receivers need no
// second format.
func watchWebhook(ctx context.Context, j render.WatchJob, m watchMsg) error {
	status, ends := "firing", time.Time{}
	if !m.firing {
		status, ends = "resolved", m.now
	}
	labels := map[string]string{"alertname": m.alert, "severity": m.severity, "cluster": j.Cluster, "node": j.Node}
	ann := map[string]string{"summary": m.text}
	if u := m.runbook(j); u != "" {
		ann["runbook_url"] = u
	}
	b, err := json.Marshal(map[string]any{
		"version": "4", "groupKey": m.alert + "/" + j.Cluster + "/" + j.Node, "truncatedAlerts": 0, "status": status,
		"receiver": "cluster-" + j.Cluster, "externalURL": "", "groupLabels": map[string]string{"alertname": m.alert},
		"commonLabels": labels, "commonAnnotations": ann,
		"alerts": []any{map[string]any{"status": status, "labels": labels, "annotations": ann,
			"startsAt": m.since.UTC(), "endsAt": ends.UTC(), "generatorURL": "", "fingerprint": m.alert + "-" + j.Node}},
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, j.WebhookURL, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return errors.Unwrap(err) // the outer error repeats the URL, which may hold a token
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return errors.New(res.Status)
	}
	return nil
}

// runbook is empty for a test, which needs no fix.
func (m watchMsg) runbook(j render.WatchJob) string {
	if m.alert == watchTestAlert {
		return ""
	}
	return j.Runbooks + "/" + m.alert
}

// secret reads a credential that lies next to the job.
func (w *Watch) secret(path string) (string, error) {
	b, err := os.ReadFile(filepath.Join(w.Root, path))
	return strings.TrimSpace(string(b)), err
}

// telegram sends plain text through the bot API, as Alertmanager does.
func (w *Watch) telegram(ctx context.Context, j render.WatchJob, m watchMsg) error {
	token, err := w.secret(render.WatchTelegramTokenPath)
	if err != nil {
		return err
	}
	text := fmt.Sprintf("[%s] %s (%s)\n%s\nSeen from: %s", watchState(m.firing), m.alert, j.Cluster, m.text, j.Node)
	if u := m.runbook(j); u != "" {
		text += "\nRunbook: " + u
	}
	b, err := json.Marshal(map[string]any{"chat_id": j.TelegramChat, "text": text})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, botAPI(j)+"/bot"+token+"/sendMessage", bytes.NewReader(b))
	if err != nil {
		return errors.New("the address or the token of the bot is not usable") // the error repeats both
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return errors.Unwrap(err) // the outer error repeats the URL, which holds the token
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return errors.New(res.Status)
	}
	return nil
}

func botAPI(j render.WatchJob) string {
	if api := strings.TrimSuffix(j.TelegramAPI, "/"); api != "" {
		return api
	}
	return "https://api.telegram.org"
}

func watchState(firing bool) string {
	if firing {
		return "FIRING"
	}
	return "RESOLVED"
}

// mailLogin opens the relay with the login and TLS that Alertmanager uses.
func (w *Watch) mailLogin(ctx context.Context, j render.WatchJob) (_ *smtp.Client, err error) {
	host, port, err := net.SplitHostPort(j.SMTPSmarthost)
	if err != nil {
		return nil, err
	}
	tc := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12,
		InsecureSkipVerify: j.SMTPTLS == "skip-verify"} //nolint:gosec // the operator's choice, as in alertmanager.yml
	var conn net.Conn
	if port == "465" {
		conn, err = (&tls.Dialer{Config: tc}).DialContext(ctx, "tcp", j.SMTPSmarthost)
	} else {
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", j.SMTPSmarthost)
	}
	if err != nil {
		return nil, err
	}
	if d, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(d)
	}
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		conn.Close()
		return nil, err
	}
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	if port != "465" && (j.SMTPTLS == "verify" || j.SMTPTLS == "skip-verify") {
		if err := c.StartTLS(tc); err != nil {
			return nil, fmt.Errorf("STARTTLS: %w", err)
		}
	}
	if j.SMTPUsername != "" {
		password, err := w.secret(render.WatchSMTPPasswordPath)
		if err != nil {
			return nil, err
		}
		if err := smtpLogin(c, host, j.SMTPUsername, password); err != nil {
			return nil, fmt.Errorf("login: %w", err)
		}
	}
	return c, nil
}

func (w *Watch) mail(ctx context.Context, j render.WatchJob, m watchMsg) error {
	c, err := w.mailLogin(ctx, j)
	if err != nil {
		return err
	}
	defer c.Close()
	from, err := mail.ParseAddress(j.SMTPFrom)
	if err != nil {
		return err
	}
	if err := c.Mail(from.Address); err != nil {
		return err
	}
	for _, to := range j.EmailTo {
		a, err := mail.ParseAddress(to)
		if err != nil {
			return err
		}
		if err := c.Rcpt(a.Address); err != nil {
			return err
		}
	}
	wc, err := c.Data()
	if err != nil {
		return err
	}
	fmt.Fprintf(wc, "From: %s\r\nTo: %s\r\nSubject: [%s] %s (%s)\r\nDate: %s\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n",
		j.SMTPFrom, strings.Join(j.EmailTo, ", "), watchState(m.firing), m.alert, j.Cluster, m.now.Format(time.RFC1123Z))
	fmt.Fprintf(wc, "%s\r\n\r\nSince: %s\r\nSeen from: %s\r\n", m.text, m.since.UTC().Format(time.RFC3339), j.Node)
	if u := m.runbook(j); u != "" {
		fmt.Fprintf(wc, "Runbook: %s (docs/runbooks in the source while the panel is down)\r\n", u)
	}
	if err := wc.Close(); err != nil {
		return err
	}
	return c.Quit()
}

// smtpLogin uses the first mechanism that the server offers of those that
// Alertmanager knows.
func smtpLogin(c *smtp.Client, host, user, password string) error {
	_, offered := c.Extension("AUTH")
	for _, m := range strings.Fields(offered) {
		switch m {
		case "CRAM-MD5":
			return c.Auth(smtp.CRAMMD5Auth(user, password))
		case "PLAIN":
			return c.Auth(smtp.PlainAuth("", user, password, host))
		case "LOGIN":
			return c.Auth(&loginAuth{user, password})
		}
	}
	return fmt.Errorf("the mail server offers no usable login (%q)", offered)
}

// loginAuth is the old LOGIN mechanism, the only one of some mail servers.
type loginAuth struct{ user, password string }

func (a *loginAuth) Start(s *smtp.ServerInfo) (string, []byte, error) {
	if !s.TLS {
		return "", nil, errors.New("unencrypted connection")
	}
	return "LOGIN", nil, nil
}

func (a *loginAuth) Next(prompt []byte, more bool) ([]byte, error) {
	if !more {
		return nil, nil
	}
	switch p := strings.ToLower(string(prompt)); {
	case strings.HasPrefix(p, "username"):
		return []byte(a.user), nil
	case strings.HasPrefix(p, "password"):
		return []byte(a.password), nil
	}
	return nil, errors.New("unexpected prompt")
}
