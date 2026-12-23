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
		Down []string `json:"down"`
	}
	_ = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&h)
	if len(h.Down) > 0 {
		return fmt.Errorf("%s on the controller %s: down", strings.Join(h.Down, ", "), addr)
	}
	return fmt.Errorf("the controller %s answers %s", addr, res.Status)
}

// send delivers through every channel of the cluster; it fails only if none
// of them took the message.
func (w *Watch) send(ctx context.Context, j render.WatchJob, firing bool, msg string, since, now time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var errs []error
	ok := false
	if j.WebhookURL != "" {
		if err := watchWebhook(ctx, j, firing, msg, since, now); err != nil {
			errs = append(errs, fmt.Errorf("webhook: %w", err))
		} else {
			ok = true
		}
	}
	if j.TelegramChat != 0 {
		if err := w.telegram(ctx, j, firing, msg); err != nil {
			errs = append(errs, fmt.Errorf("messenger bot: %w", err))
		} else {
			ok = true
		}
	}
	if len(j.EmailTo) > 0 {
		if err := w.mail(ctx, j, firing, msg, since, now); err != nil {
			errs = append(errs, fmt.Errorf("mail: %w", err))
		} else {
			ok = true
		}
	}
	if ok {
		for _, err := range errs {
			w.Log.Warn("controller watch: one channel failed", "err", err)
		}
		return nil
	}
	return errors.Join(errs...)
}

const watchAlert = "ControllerUnreachable"

// watchWebhook posts the same JSON as Alertmanager, so receivers need no
// second format.
func watchWebhook(ctx context.Context, j render.WatchJob, firing bool, msg string, since, now time.Time) error {
	status, ends := "firing", time.Time{}
	if !firing {
		status, ends = "resolved", now
	}
	labels := map[string]string{"alertname": watchAlert, "severity": "critical", "cluster": j.Cluster, "node": j.Node}
	ann := map[string]string{"summary": msg, "runbook_url": j.Runbooks + "/" + watchAlert}
	b, err := json.Marshal(map[string]any{
		"version": "4", "groupKey": watchAlert + "/" + j.Cluster + "/" + j.Node, "truncatedAlerts": 0, "status": status,
		"receiver": "cluster-" + j.Cluster, "externalURL": "", "groupLabels": map[string]string{"alertname": watchAlert},
		"commonLabels": labels, "commonAnnotations": ann,
		"alerts": []any{map[string]any{"status": status, "labels": labels, "annotations": ann,
			"startsAt": since.UTC(), "endsAt": ends.UTC(), "generatorURL": "", "fingerprint": watchAlert + "-" + j.Node}},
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

// secret reads a credential that lies next to the job.
func (w *Watch) secret(path string) (string, error) {
	b, err := os.ReadFile(filepath.Join(w.Root, path))
	return strings.TrimSpace(string(b)), err
}

// telegram sends plain text through the bot API, as Alertmanager does.
func (w *Watch) telegram(ctx context.Context, j render.WatchJob, firing bool, msg string) error {
	token, err := w.secret(render.WatchTelegramTokenPath)
	if err != nil {
		return err
	}
	api := strings.TrimSuffix(j.TelegramAPI, "/")
	if api == "" {
		api = "https://api.telegram.org"
	}
	text := fmt.Sprintf("[%s] %s (%s)\n%s\nSeen from: %s\nRunbook: %s/%s", watchState(firing), watchAlert, j.Cluster, msg, j.Node, j.Runbooks, watchAlert)
	b, err := json.Marshal(map[string]any{"chat_id": j.TelegramChat, "text": text})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, api+"/bot"+token+"/sendMessage", bytes.NewReader(b))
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

func watchState(firing bool) string {
	if firing {
		return "FIRING"
	}
	return "RESOLVED"
}

// mail uses the relay with the login and TLS that Alertmanager uses.
func (w *Watch) mail(ctx context.Context, j render.WatchJob, firing bool, msg string, since, now time.Time) error {
	host, port, err := net.SplitHostPort(j.SMTPSmarthost)
	if err != nil {
		return err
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
		return err
	}
	if d, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(d)
	}
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		conn.Close()
		return err
	}
	defer c.Close()
	if port != "465" && (j.SMTPTLS == "verify" || j.SMTPTLS == "skip-verify") {
		if err := c.StartTLS(tc); err != nil {
			return fmt.Errorf("STARTTLS: %w", err)
		}
	}
	if j.SMTPUsername != "" {
		password, err := w.secret(render.WatchSMTPPasswordPath)
		if err != nil {
			return err
		}
		if err := smtpLogin(c, host, j.SMTPUsername, password); err != nil {
			return fmt.Errorf("login: %w", err)
		}
	}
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
		j.SMTPFrom, strings.Join(j.EmailTo, ", "), watchState(firing), watchAlert, j.Cluster, now.Format(time.RFC1123Z))
	fmt.Fprintf(wc, "%s\r\n\r\nSince: %s\r\nSeen from: %s\r\nRunbook: %s/%s (docs/runbooks in the source while the panel is down)\r\n",
		msg, since.UTC().Format(time.RFC3339), j.Node, j.Runbooks, watchAlert)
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
