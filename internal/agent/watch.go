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
	if len(j.EmailTo) > 0 {
		if err := watchMail(ctx, j, firing, msg, since, now); err != nil {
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

// watchMail uses the relay as Alertmanager does: no login, and TLS only on
// the submission port 465.
func watchMail(ctx context.Context, j render.WatchJob, firing bool, msg string, since, now time.Time) error {
	host, port, err := net.SplitHostPort(j.SMTPSmarthost)
	if err != nil {
		return err
	}
	var conn net.Conn
	if port == "465" {
		conn, err = (&tls.Dialer{Config: &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}}).DialContext(ctx, "tcp", j.SMTPSmarthost)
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
	state := "FIRING"
	if !firing {
		state = "RESOLVED"
	}
	wc, err := c.Data()
	if err != nil {
		return err
	}
	fmt.Fprintf(wc, "From: %s\r\nTo: %s\r\nSubject: [%s] %s (%s)\r\nDate: %s\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n",
		j.SMTPFrom, strings.Join(j.EmailTo, ", "), state, watchAlert, j.Cluster, now.Format(time.RFC1123Z))
	fmt.Fprintf(wc, "%s\r\n\r\nSince: %s\r\nSeen from: %s\r\nRunbook: %s/%s (docs/runbooks in the source while the panel is down)\r\n",
		msg, since.UTC().Format(time.RFC3339), j.Node, j.Runbooks, watchAlert)
	if err := wc.Close(); err != nil {
		return err
	}
	return c.Quit()
}
