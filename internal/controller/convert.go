package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// convertNode is the part of the agent API conversions need.
type convertNode interface {
	browserNode
	ConvertPlan(ctx context.Context, r agent.ConvertRequest) (*agent.ConvertPlan, error)
	StartConvertStep(ctx context.Context, r agent.ConvertRequest) (*agent.TableOpRun, error)
}

// ConvertBody starts, continues or cancels a conversion.
type ConvertBody struct {
	agent.ConvertRequest
	Action string `json:"action"` // start | continue | cancel
}

func (t *browserTarget) converter() (convertNode, error) {
	n, ok := t.conn.Nodes[t.primary].(convertNode)
	if !ok {
		return nil, fmt.Errorf("the agent of the primary %s cannot convert tables; update it", t.primary)
	}
	return n, nil
}

func (s *Server) browseConvertPlan(w http.ResponseWriter, r *http.Request) {
	var req agent.ConvertRequest
	if !browserBody(w, r, &req) {
		return
	}
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), "")
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	n, err := t.converter()
	if err != nil {
		writeErr(w, http.StatusNotImplemented, err)
		return
	}
	p, err := n.ConvertPlan(r.Context(), req)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if p.Facts.State == nil && !p.Blocked {
		if err := t.checkSpace(r.Context(), uint64(p.NeedBytes)); err != nil {
			p.Blocked = true
			p.Findings = append(p.Findings, agent.LifetimeFinding{Level: "blocker", Message: "The second copy does not fit: " + err.Error() + "."})
		}
	}
	if f := weakConvertFinding(t.c); f != nil && p.Facts.State == nil {
		p.Findings = append(p.Findings, *f)
	}
	writeJSON(w, http.StatusOK, p)
}

// weakConvertFinding warns about replicas the copy does not wait for.
func weakConvertFinding(c *spec.Cluster) *agent.LifetimeFinding {
	var weak []string
	for _, sv := range c.With(spec.RoleDB) {
		if sv.WeakNetwork {
			weak = append(weak, sv.Name)
		}
	}
	if len(weak) == 0 {
		return nil
	}
	then := "it then catches up from the backup repository."
	if c.Backup.WithoutRepository {
		then = "there is no backup repository, so it then needs a rebuild."
	}
	return &agent.LifetimeFinding{Level: "warning", Message: fmt.Sprintf("The copy does not wait for %s (weak network). A large table can push such a replica past the WAL limit; %s", strings.Join(weak, ", "), then)}
}

func (s *Server) browseConvert(w http.ResponseWriter, r *http.Request) {
	reason, ok := browserReason(w, r)
	var b ConvertBody
	if !ok || !browserBody(w, r, &b) {
		return
	}
	if b.Action != "start" && b.Action != "continue" && b.Action != "cancel" {
		writeErr(w, http.StatusBadRequest, errors.New("action must be start, continue or cancel"))
		return
	}
	t, err := s.browserTarget(r.Context(), r.PathValue("name"), "")
	if err != nil {
		writeBrowserErr(w, err)
		return
	}
	n, err := t.converter()
	if err != nil {
		writeErr(w, http.StatusNotImplemented, err)
		return
	}
	p, err := n.ConvertPlan(r.Context(), b.ConvertRequest)
	switch {
	case err != nil:
	case b.Action == "start" && p.Blocked:
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "this table cannot be converted: see findings", "findings": p.Findings})
		return
	case b.Action != "start" && p.Facts.State == nil:
		err = errors.New("no conversion of this table is under way")
	}
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	args, _ := json.Marshal(b)
	kind := "table.convert"
	if b.Action == "cancel" {
		kind = "table.convert_cancel"
	}
	s.startTableJob(w, r, t, s.tableSlot(t.c.Name, b.Database, b.Schema, b.Table), kind, reason+" "+string(args), func(ctx context.Context, job func() string, emit func(orchestrator.Event)) error {
		ev := func(st orchestrator.Status, f string, a ...any) {
			emit(orchestrator.Event{Stage: "convert", Node: t.primary, Status: st, Detail: fmt.Sprintf(f, a...)})
		}
		err := s.convert(ctx, t, n, b, func() bool { return s.browser.stopped(job()) }, ev)
		if err != nil {
			ev(orchestrator.Failed, "%s", err.Error())
		}
		return err
	})
}

// convertRetry is the pause after a lock was not free.
var convertRetry = 10 * time.Second

// convertApplied is how few logged changes one round must find before the
// tables are exchanged: the rest is applied under the lock.
const convertApplied = 2000

func (s *Server) convert(ctx context.Context, t *browserTarget, n convertNode, b ConvertBody, stopped func() bool, ev func(orchestrator.Status, string, ...any)) error {
	r := b.ConvertRequest
	step := func(name string) (string, error) {
		r.Step = name
		for try := 1; ; try++ {
			out, err := t.wait(ctx, n, func() (*agent.TableOpRun, error) { return n.StartConvertStep(ctx, r) })
			if err == nil || try == 12 || !(strings.Contains(err.Error(), "lock timeout") || strings.Contains(err.Error(), "changed a moment ago")) {
				return out, err
			}
			ev(orchestrator.Started, "the table is in use by a long transaction, trying again (%d of 12)", try+1)
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(convertRetry):
			}
			if stopped() {
				return "", errors.New("stopped on request")
			}
		}
	}
	if b.Action == "cancel" {
		_, err := step("cancel")
		if err == nil {
			ev(orchestrator.OK, "the conversion is cancelled; the table is as it was")
		}
		return err
	}
	p, err := n.ConvertPlan(ctx, r)
	if err != nil {
		return err
	}
	if b.Action == "start" {
		if err := t.checkSpace(ctx, uint64(p.NeedBytes)); err != nil {
			return err
		}
		if _, err := step("start"); err != nil {
			return fmt.Errorf("nothing was changed: %w", err)
		}
		ev(orchestrator.OK, "new table created; changes to the table are logged from now on")
	}
	// From here on the state is in the database.
	unfinished := func(err error) error {
		return fmt.Errorf("%w. The table works as before, but its changes are logged until you continue or cancel the conversion", err)
	}
	if p, err = n.ConvertPlan(ctx, r); err != nil {
		return unfinished(err)
	}
	st := p.Facts.State
	if st == nil {
		return errors.New("the conversion is gone: was it cancelled?")
	}
	total := max(p.Facts.Rows, 1)
	ranges := int64(1)
	if p.Ranges {
		ranges = int64(max(p.Chunks, 1))
	}
	if h := p.Facts.Hyper; h != nil {
		ranges = int64(max(h.Chunks, 1))
	}
	lt, _ := t.conn.Nodes[t.primary].(lifetimeNode)
	phase := st.Phase
	said := time.Time{}
	for phase == "copy" {
		if stopped() {
			return unfinished(errors.New("stopped on request"))
		}
		if err := t.checkSpace(ctx, uint64(2*p.NeedBytes/ranges)); err != nil {
			return unfinished(err)
		}
		if lt != nil {
			if err := s.waitReplicas(ctx, t.c, lt, func(_ string, st orchestrator.Status, f string, a ...any) { ev(st, f, a...) }); err != nil {
				return unfinished(err)
			}
		}
		out, err := step("copy")
		if err != nil {
			return unfinished(err)
		}
		var at struct {
			CopiedTo string `json:"copied_to"`
			Rows     int64  `json:"rows"`
			Phase    string `json:"phase"`
		}
		if err := json.Unmarshal([]byte(out), &at); err != nil {
			return unfinished(err)
		}
		if phase = at.Phase; phase == "copy" && time.Since(said) > 5*time.Second {
			said = time.Now()
			ev(orchestrator.Started, "copied %d rows, up to %s (about %d%%)", at.Rows, at.CopiedTo, min(99, at.Rows*100/total))
		}
		if phase != "copy" {
			ev(orchestrator.OK, "copied %d rows", at.Rows)
		}
	}
	if phase == "index" {
		if stopped() {
			return unfinished(errors.New("stopped on request"))
		}
		ev(orchestrator.Started, "building the indexes")
		if _, err := step("index"); err != nil {
			return unfinished(err)
		}
		ev(orchestrator.OK, "indexes built")
	}
	for round := 1; ; round++ {
		if stopped() {
			return unfinished(errors.New("stopped on request"))
		}
		out, err := step("apply")
		if err != nil {
			return unfinished(err)
		}
		var done int64
		if _, err := fmt.Sscan(out, &done); err != nil {
			return unfinished(fmt.Errorf("unexpected answer %q", out))
		}
		if done < convertApplied {
			break
		}
		if round%10 == 1 {
			ev(orchestrator.Started, "repeating the changes made meanwhile (round %d)", round)
		}
	}
	ev(orchestrator.Started, "exchanging the tables; the table is locked for a moment")
	out, err := step("swap")
	if err != nil {
		return unfinished(err)
	}
	old := out[strings.LastIndex(out, "\n")+1:]
	ev(orchestrator.OK, "done. The old copy is kept as %s; delete it when you have checked the new table", old)
	return nil
}
