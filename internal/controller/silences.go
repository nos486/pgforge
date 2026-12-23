package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Silence keeps matching alerts of one cluster from being sent for a while.
// They still show in the panel.
type Silence struct {
	ID       string    `json:"id"`
	Alert    string    `json:"alert,omitempty"` // empty: every alert
	Node     string    `json:"node,omitempty"`  // empty: every server
	Severity string    `json:"severity,omitempty"`
	Slot     string    `json:"slot,omitempty"`    // empty: every replication slot
	Replica  string    `json:"replica,omitempty"` // empty: every replica
	Until    time.Time `json:"until"`
	By       string    `json:"by"`
	Reason   string    `json:"reason"`
}

// maxSilence keeps a forgotten silence from hiding a problem for good.
const maxSilence = 30 * 24 * time.Hour

type amMatcher struct {
	Name    string `json:"name"`
	Value   string `json:"value"`
	IsRegex bool   `json:"isRegex"`
	IsEqual bool   `json:"isEqual"`
}

type amSilence struct {
	ID        string      `json:"id,omitempty"`
	Matchers  []amMatcher `json:"matchers"`
	StartsAt  time.Time   `json:"startsAt"`
	EndsAt    time.Time   `json:"endsAt"`
	CreatedBy string      `json:"createdBy"`
	Comment   string      `json:"comment"`
	Status    *struct {
		State string `json:"state"`
	} `json:"status,omitempty"`
}

// alertmanager calls the Alertmanager API v2.
func (s *Server) alertmanager(ctx context.Context, method, path string, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.MonitoringURLs.alerts()+"/api/v2"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return errors.New("Alertmanager does not answer")
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 500))
		return fmt.Errorf("Alertmanager answers %s: %s", res.Status, strings.TrimSpace(string(b)))
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(res.Body, 16<<20)).Decode(out)
}

// silences lists the active silences of a cluster.
func (s *Server) silences(ctx context.Context, cluster string) ([]Silence, error) {
	var l []amSilence
	if err := s.alertmanager(ctx, http.MethodGet, "/silences?filter="+url.QueryEscape(fmt.Sprintf("cluster=%q", cluster)), nil, &l); err != nil {
		return nil, err
	}
	out := []Silence{}
	for _, a := range l {
		if a.Status == nil || a.Status.State == "expired" {
			continue
		}
		x := Silence{ID: a.ID, Until: a.EndsAt, By: a.CreatedBy, Reason: a.Comment}
		mine := false
		for _, m := range a.Matchers {
			switch m.Name {
			case "cluster":
				mine = m.Value == cluster && m.IsEqual && !m.IsRegex
			case "alertname":
				if m.IsEqual {
					x.Alert = m.Value
				}
			case "node":
				x.Node = m.Value
			case "severity":
				x.Severity = m.Value
			case "slot":
				x.Slot = m.Value
			case "replica":
				x.Replica = m.Value
			}
		}
		if mine {
			out = append(out, x)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Until.Before(out[j].Until) })
	return out, nil
}

func (s *Server) addSilence(ctx context.Context, cluster string, x Silence) (string, error) {
	m := []amMatcher{{Name: "cluster", Value: cluster, IsEqual: true}}
	if x.Alert != "" {
		m = append(m, amMatcher{Name: "alertname", Value: x.Alert, IsEqual: true})
	} else if x.Node == "" {
		// Somebody waits for a test alert, also right after an Apply.
		m = append(m, amMatcher{Name: "alertname", Value: testAlert})
	}
	if x.Node != "" {
		m = append(m, amMatcher{Name: "node", Value: x.Node, IsEqual: true})
	}
	if x.Severity != "" {
		m = append(m, amMatcher{Name: "severity", Value: x.Severity, IsRegex: true, IsEqual: true})
	}
	for name, v := range map[string]string{"slot": x.Slot, "replica": x.Replica} {
		if v != "" {
			m = append(m, amMatcher{Name: name, Value: v, IsEqual: true})
		}
	}
	var res struct {
		SilenceID string `json:"silenceID"`
	}
	err := s.alertmanager(ctx, http.MethodPost, "/silences", amSilence{ID: x.ID, Matchers: m, StartsAt: time.Now().UTC(), EndsAt: x.Until.UTC(), CreatedBy: x.By, Comment: x.Reason}, &res)
	return res.SilenceID, err
}

func (s *Server) getSilences(w http.ResponseWriter, r *http.Request) {
	if _, err := s.Store.GetCluster(r.Context(), r.PathValue("name")); err != nil {
		writeStoreErr(w, err)
		return
	}
	l, err := s.silences(r.Context(), r.PathValue("name"))
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"silences": l})
}

var alertName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*$`)

func (s *Server) postSilence(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c, err := s.loadSpec(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	var in struct {
		Alert   string `json:"alert"`
		Node    string `json:"node"`
		Minutes int    `json:"minutes"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	d := time.Duration(in.Minutes) * time.Minute
	if in.Minutes < 1 || in.Minutes > int(maxSilence/time.Minute) {
		writeErr(w, http.StatusBadRequest, errors.New("minutes must be between 1 and 43200 (30 days)"))
		return
	}
	if !alertName.MatchString(in.Alert) {
		writeErr(w, http.StatusBadRequest, errors.New("alert must be the name of an alert"))
		return
	}
	if in.Node != "" {
		known := false
		for _, sv := range c.Servers {
			known = known || sv.Name == in.Node
		}
		if !known {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("the cluster has no server %q", in.Node))
			return
		}
	}
	x := Silence{Alert: in.Alert, Node: in.Node, Until: time.Now().Add(d), By: actor(r), Reason: reason}
	if x.ID, err = s.addSilence(r.Context(), name, x); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "alert.silence", name, fmt.Sprintf("%s on %s for %s: %s", in.Alert, orAll(in.Node), d, reason))
	writeJSON(w, http.StatusCreated, x)
}

func orAll(node string) string {
	if node == "" {
		return "every server"
	}
	return node
}

func (s *Server) deleteSilence(w http.ResponseWriter, r *http.Request) {
	name, id := r.PathValue("name"), r.PathValue("id")
	l, err := s.silences(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	for _, x := range l {
		if x.ID != id {
			continue // another cluster's silence is not found here
		}
		if err := s.alertmanager(r.Context(), http.MethodDelete, "/silence/"+url.PathEscape(id), nil, nil); err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		_ = s.Store.Audit(r.Context(), actor(r), "alert.unsilence", name, x.Alert+" on "+orAll(x.Node))
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeErr(w, http.StatusNotFound, errors.New("no such silence"))
}

const testAlert = "TestAlert"

// postTestAlert sends a harmless alert through the cluster's real route, so
// somebody can check that the webhook and the mailbox receive it. The servers
// that report a dead controller have their own way out and send one each.
func (s *Server) postTestAlert(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c, err := s.loadSpec(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if !c.Monitoring.HasReceiver() {
		writeErr(w, http.StatusConflict, errors.New("the cluster has no receiver yet: set a webhook, e-mail or bot in the alert settings"))
		return
	}
	now := time.Now().UTC()
	err = s.alertmanager(r.Context(), http.MethodPost, "/alerts", []any{map[string]any{
		// Alertmanager groups by node. A new one each time, or a second test would wait
		// five minutes for the group of the first and be over by then.
		"labels":      map[string]string{"alertname": testAlert, "severity": "info", "cluster": name, "node": "test-" + now.Format("150405")},
		"annotations": map[string]string{"summary": "Test alert of cluster " + name + ", sent by " + actor(r) + " from the panel. Nothing is wrong."},
		"startsAt":    now, "endsAt": now.Add(2 * time.Minute),
	}}, nil)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "alert.test", name, "test alert sent")
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "Sent. Alertmanager delivers it within a minute, and tells when it ends.",
		"watchers": s.testWatchers(r.Context(), c)})
}

// watcherTest is what one server that reports a dead controller said about
// one way to the people.
type watcherTest struct {
	Server  string `json:"server"`
	Channel string `json:"channel,omitempty"` // empty: the server itself could not be asked
	Error   string `json:"error,omitempty"`
}

func (s *Server) testWatchers(ctx context.Context, c *spec.Cluster) []watcherTest {
	out := []watcherTest{}
	l := render.Watchers(c)
	if len(l) == 0 {
		return out
	}
	conn, _, err := s.connect(ctx, c)
	if err != nil {
		for _, sv := range l {
			out = append(out, watcherTest{Server: sv.Name, Error: err.Error()})
		}
		return out
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	res := make([][]watcherTest, len(l))
	var wg sync.WaitGroup
	for i, sv := range l {
		wg.Go(func() {
			n, ok := conn.Nodes[sv.Name].(interface {
				TestWatch(context.Context) ([]agent.WatchDelivery, error)
			})
			if !ok {
				res[i] = []watcherTest{{Server: sv.Name, Error: "no connection"}}
				return
			}
			ways, err := n.TestWatch(ctx)
			if err != nil {
				res[i] = []watcherTest{{Server: sv.Name, Error: err.Error()}}
				return
			}
			for _, d := range ways {
				res[i] = append(res[i], watcherTest{Server: sv.Name, Channel: d.Channel, Error: d.Error})
			}
		})
	}
	wg.Wait()
	return slices.Concat(res...)
}

// getAlertRules lists what is watched on a cluster, with the cluster's changes.
func (s *Server) getAlertRules(w http.ResponseWriter, r *http.Request) {
	c, err := s.loadSpec(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	l, err := render.AlertRules(c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rules": l, "overrides": c.Monitoring.Alerts})
}

// quietJob: these jobs restart nothing and cause no alerts of their own, and the
// ones that copy data take hours: a warning in that time is real. For alert-settings a
// test alert follows.
func quietJob(kind string) bool {
	switch kind {
	case "alert-settings", "backup", "logical-backup", "logical-test", "logical-restore", "pitr-side":
		return true
	}
	return false
}

// jobSilenceFor is short and renewed while the job runs, so a controller that
// dies during a job does not leave a cluster muted.
const jobSilenceFor = 15 * time.Minute

// jobSilence mutes the expected noise of a job (restarts, short lag). Critical
// alerts are still sent. The returned function ends it.
func (s *Server) jobSilence(cluster, kind, who string) func() {
	x := Silence{Severity: "warning|info", By: who, Reason: "PGForge job: " + kind}
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(jobSilenceFor / 3)
		defer t.Stop()
		for {
			x.Until = time.Now().Add(jobSilenceFor)
			// Without an Alertmanager nothing would be sent anyway.
			if id, err := s.addSilence(context.Background(), cluster, x); err == nil {
				x.ID = id
			}
			select {
			case <-t.C:
				continue
			case <-done:
			}
			if x.ID != "" {
				// Restarted services need a moment until their alerts are quiet again.
				x.Until = time.Now().Add(2 * time.Minute)
				_, _ = s.addSilence(context.Background(), cluster, x)
			}
			return
		}
	}()
	return func() { close(done) }
}
