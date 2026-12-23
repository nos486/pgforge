package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/tune"
)

// A planned stop: a person turns servers off for some hours. PGForge checks
// first what that does to the cluster (plannedstopcheck.go), moves the primary
// role away, keeps the expected alerts quiet, and watches until the servers are
// back and have caught up. It never turns a machine off or on itself.

// Phases of a planned stop.
const (
	stopReady    = "ready"       // the servers may be turned off now
	stopOff      = "off"         // at least one of them does not answer
	stopCatching = "catching-up" // all answer again, and something is not in order yet
	stopDone     = "done"
)

// A server that answers again counts as back after its work when it was
// restarted, or was away for this long. A weak link is often cut for less.
const stopCut = 30 * time.Minute

// plannedStop is the newest planned stop of a cluster.
type plannedStop struct {
	ID      string   `json:"id"`
	Servers []string `json:"servers"`
	// Site: a whole DR site is off, not only some of its servers.
	Site    bool       `json:"site,omitempty"`
	By      string     `json:"by"`
	Reason  string     `json:"reason"`
	Started time.Time  `json:"started"`
	Until   time.Time  `json:"until"`
	Phase   string     `json:"phase"`
	OffAt   *time.Time `json:"off_at,omitempty"`
	BackAt  *time.Time `json:"back_at,omitempty"`
	EndedAt *time.Time `json:"ended_at,omitempty"`
	// Lacking is what is not in order yet after the servers came back.
	Lacking []string `json:"lacking,omitempty"`
	// Notes need a person.
	Notes []string `json:"notes,omitempty"`
	// Result says how it ended; OK is false when nobody checked the servers.
	Result string `json:"result,omitempty"`
	OK     bool   `json:"ok,omitempty"`

	Boot       map[string]string `json:"boot,omitempty"` // server -> boot ID before
	Quiet      []stopSilence     `json:"quiet,omitempty"`
	QuietUntil time.Time         `json:"quiet_until,omitzero"`
	QuietError string            `json:"quiet_error,omitempty"`
}

// stopSilence is one silence of a stop. A DR site's stop also has one on its
// primary site.
type stopSilence struct {
	Cluster string `json:"cluster"`
	Silence
}

func (st *plannedStop) open() bool { return st != nil && st.Phase != stopDone }

func (st *plannedStop) who() string { return strings.Join(st.Servers, ", ") }

func stopKey(cluster string) string { return "planned-stop/" + cluster }

func (s *Server) plannedStop(ctx context.Context, cluster string) (*plannedStop, error) {
	v, err := s.Store.Setting(ctx, stopKey(cluster))
	if err != nil || v == "" {
		return nil, err
	}
	var st plannedStop
	return &st, json.Unmarshal([]byte(v), &st)
}

func (s *Server) setPlannedStop(ctx context.Context, cluster string, st *plannedStop) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return s.Store.SetState(context.WithoutCancel(ctx), stopKey(cluster), string(b))
}

// stopRequest is the body of the check and of the start.
type stopRequest struct {
	Servers []string `json:"servers"`
	Minutes int      `json:"minutes"`
	// Accept goes on although the check found risks. Blockers stay blockers.
	Accept bool `json:"accept,omitempty"`
}

func (s *Server) getPlannedStop(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if _, err := s.Store.GetCluster(r.Context(), name); err != nil {
		writeStoreErr(w, err)
		return
	}
	st, err := s.plannedStop(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"stop": st})
}

// stopPlanFor reads the request and checks it; on an error it has answered.
func (s *Server) stopPlanFor(w http.ResponseWriter, r *http.Request) (*siteCtx, stopRequest, *stopPlan, bool) {
	var in stopRequest
	if err := decodeBody(w, r, &in); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return nil, in, nil, false
	}
	sc, err := s.siteContext(r.Context(), r.PathValue("name"), nil)
	if err != nil {
		writeStoreErr(w, err)
		return nil, in, nil, false
	}
	slices.Sort(in.Servers)
	in.Servers = slices.Compact(in.Servers)
	if err := in.valid(sc.c); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return nil, in, nil, false
	}
	old, err := s.plannedStop(r.Context(), sc.c.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return nil, in, nil, false
	}
	if old.open() && !slices.Equal(old.Servers, in.Servers) {
		writeErr(w, http.StatusConflict, fmt.Errorf("a planned stop of %s is still open. End it first, or wait until that server has caught up", old.who()))
		return nil, in, nil, false
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	p, err := s.planStop(ctx, sc, in)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return nil, in, nil, false
	}
	return sc, in, p, true
}

func (s *Server) checkPlannedStop(w http.ResponseWriter, r *http.Request) {
	if _, _, p, ok := s.stopPlanFor(w, r); ok {
		writeJSON(w, http.StatusOK, p)
	}
}

// startPlannedStop prepares the cluster for the stop. For servers whose stop
// is open already it sets a new end.
func (s *Server) startPlannedStop(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	sc, in, p, ok := s.stopPlanFor(w, r)
	if !ok {
		return
	}
	if p.Blocked || p.Risk && !in.Accept {
		msg := "this stop is not safe: " + strings.Join(p.texts(stopBlocker), " ")
		if !p.Blocked {
			msg = "this stop has a risk that has to be accepted (accept): " + strings.Join(p.texts(stopRisk), " ")
		}
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": msg, "plan": p})
		return
	}
	who, name := actor(r), sc.c.Name
	s.startJob(w, r, "planned-stop", name, sc.version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		primary := p.Primary
		if p.MoveTo != "" {
			var err error
			if primary, err = s.executor(sc.c, sc.c, pgconfig.Plan{}, sc.conn, sc.secrets, emit).Switchover(ctx, p.MoveTo); err != nil {
				return primary, fmt.Errorf("do not turn %s off yet: %w", strings.Join(in.Servers, ", "), err)
			}
		}
		s.stops.Lock()
		defer s.stops.Unlock()
		old, err := s.plannedStop(ctx, name)
		if err != nil {
			return primary, err
		}
		now := s.now().UTC()
		st := &plannedStop{ID: newID(), Servers: in.Servers, Started: now, Phase: stopReady, Boot: p.boot}
		if old.open() {
			if !slices.Equal(old.Servers, in.Servers) {
				return primary, fmt.Errorf("a planned stop of %s was started meanwhile", old.who())
			}
			st = old
		}
		// The start of a stop that is open already is its new end.
		before := st.Quiet
		st.Site, st.By, st.Reason, st.Until = p.Site, who, reason, now.Add(time.Duration(in.Minutes)*time.Minute)
		st.Quiet, st.Notes = p.quiet, nil
		s.quietStop(ctx, st, st.Until)
		s.endQuiet(ctx, before, 0)
		if err := s.setPlannedStop(ctx, name, st); err != nil {
			s.endQuiet(ctx, st.Quiet, 0)
			return primary, err
		}
		if st.QuietError != "" {
			emit(orchestrator.Event{Stage: "alerts", Status: orchestrator.Skipped, Detail: "the alerts are not quiet yet, PGForge tries again: " + st.QuietError})
		} else {
			emit(orchestrator.Event{Stage: "alerts", Status: orchestrator.OK, Detail: "the alerts that this stop causes are quiet until " + st.Until.Format("2006-01-02 15:04 UTC")})
		}
		if st.Phase == stopReady {
			emit(orchestrator.Event{Stage: "ready", Status: orchestrator.OK, Detail: st.who() + " can be turned off now"})
		}
		return primary, nil
	})
}

// endPlannedStop ends the watch and sends the alerts again.
func (s *Server) endPlannedStop(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	name := r.PathValue("name")
	s.stops.Lock()
	defer s.stops.Unlock()
	st, err := s.plannedStop(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if !st.open() {
		writeErr(w, http.StatusNotFound, errors.New("no planned stop is open on this cluster"))
		return
	}
	s.endQuiet(r.Context(), st.Quiet, 0)
	st.finish(s.now(), false, "Ended by "+actor(r)+". PGForge did not check that "+st.who()+" caught up.")
	if err := s.setPlannedStop(r.Context(), name, st); err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "planned-stop.end", name, st.who()+": "+reason)
	writeJSON(w, http.StatusOK, map[string]any{"stop": st})
}

func (st *plannedStop) finish(now time.Time, ok bool, result string) {
	at := now.UTC()
	st.Phase, st.EndedAt, st.OK, st.Result = stopDone, &at, ok, result
	st.Quiet, st.QuietError, st.Lacking, st.Notes, st.Boot = nil, "", nil, nil, nil
}

// quietStop makes or prolongs the silences of a stop.
func (s *Server) quietStop(ctx context.Context, st *plannedStop, until time.Time) {
	st.QuietUntil, st.QuietError = until.UTC(), ""
	for i := range st.Quiet {
		q := &st.Quiet[i]
		q.Until, q.By, q.Reason = until, st.By, "planned stop of "+st.who()+": "+st.Reason
		id, err := s.addSilence(ctx, q.Cluster, q.Silence)
		if err != nil && q.ID != "" { // somebody ended it, or Alertmanager lost it
			q.ID = ""
			id, err = s.addSilence(ctx, q.Cluster, q.Silence)
		}
		if err != nil {
			st.QuietError = err.Error()
			continue
		}
		q.ID = id
	}
}

// endQuiet ends silences, after a grace time when one is given. One that
// cannot be ended now runs out by itself.
func (s *Server) endQuiet(ctx context.Context, l []stopSilence, grace time.Duration) {
	ctx = context.WithoutCancel(ctx)
	for _, q := range l {
		if q.ID == "" {
			continue
		}
		var err error
		if grace > 0 {
			q.Until = time.Now().Add(grace)
			_, err = s.addSilence(ctx, q.Cluster, q.Silence)
		} else {
			err = s.alertmanager(ctx, http.MethodDelete, "/silence/"+q.ID, nil, nil)
		}
		if err != nil && s.Log != nil {
			s.Log.Warn("end the silence of a planned stop", "cluster", q.Cluster, "err", err)
		}
	}
}

// StopLoop follows the planned stops until ctx ends.
func (s *Server) StopLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.watchStops(ctx)
		}
	}
}

func (s *Server) watchStops(ctx context.Context) {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return
	}
	var wg sync.WaitGroup
	for _, row := range rows {
		wg.Go(func() {
			if err := s.watchStop(ctx, row.Name); err != nil && ctx.Err() == nil && s.Log != nil {
				s.Log.Warn("planned stop", "cluster", row.Name, "err", err)
			}
		})
	}
	wg.Wait()
}

func (s *Server) watchStop(ctx context.Context, name string) error {
	st, err := s.plannedStop(ctx, name)
	if err != nil || !st.open() {
		return err
	}
	octx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	seen, err := s.observeStop(octx, name, st)
	if err != nil {
		return err
	}
	s.stops.Lock()
	defer s.stops.Unlock()
	cur, err := s.plannedStop(ctx, name)
	if err != nil || !cur.open() || !reflect.DeepEqual(cur, st) {
		return err // changed while the servers were asked; the next round looks again
	}
	now := s.now()
	event := st.advance(seen, now)
	switch {
	case !st.open():
		// What just came back needs a moment until its alerts are quiet again.
		s.endQuiet(ctx, cur.Quiet, 5*time.Minute)
	case st.Phase == stopCatching && now.Before(st.BackAt.Add(24*time.Hour)) && st.QuietUntil.Before(now.Add(10*time.Minute)):
		s.quietStop(ctx, st, now.Add(30*time.Minute))
	case st.QuietError != "" && now.Before(st.QuietUntil):
		s.quietStop(ctx, st, st.QuietUntil)
	}
	if reflect.DeepEqual(cur, st) {
		return nil
	}
	if err := s.setPlannedStop(ctx, name, st); err != nil {
		return err
	}
	if event != "" {
		_ = s.Store.Audit(ctx, "pgforge", "planned-stop."+st.Phase, name, event)
	}
	return nil
}

// stopSeen is what one look at the cluster found.
type stopSeen struct {
	gone    []string          // servers of the stop that the cluster no longer has
	up      map[string]string // servers of the stop that answer -> boot ID, may be empty
	lacking []string          // what is not in order yet
	notes   []string
}

// advance moves the stop on. It returns what the audit log should say.
func (st *plannedStop) advance(seen stopSeen, now time.Time) (event string) {
	at := now.UTC()
	if len(seen.gone) > 0 {
		st.finish(now, false, strings.Join(seen.gone, ", ")+" was removed from the cluster.")
		return st.Result
	}
	st.Notes, st.Lacking = seen.notes, nil
	allUp := len(seen.up) == len(st.Servers)
	if !allUp {
		if st.Phase != stopOff {
			if st.Phase == stopReady {
				st.OffAt = &at
			}
			st.Phase, st.BackAt = stopOff, nil
			event = st.who() + " is off"
		}
		if late := now.Sub(st.Until); late > 0 {
			st.Notes = append(st.Notes, "It should have been back "+humanTime(late)+" ago. Its alerts are sent again.")
		}
		return event
	}
	if st.Phase == stopOff {
		restarted := false
		for n, id := range seen.up {
			restarted = restarted || id != "" && st.Boot[n] != "" && id != st.Boot[n]
		}
		if !restarted && now.Sub(*st.OffAt) < stopCut {
			st.Phase, st.OffAt = stopReady, nil // only the link was cut
			event = st.who() + " answers again and was not restarted"
		} else {
			st.Phase, st.BackAt = stopCatching, &at
			event = st.who() + " is back"
		}
	}
	switch {
	case st.Phase == stopReady && !now.Before(st.Until):
		st.finish(now, true, st.who()+" was not turned off in the planned time.")
		return st.Result
	case st.Phase == stopCatching && len(seen.lacking) == 0:
		st.finish(now, true, st.who()+" was off for "+humanTime(st.BackAt.Sub(*st.OffAt))+" and is in order again.")
		return st.Result
	case st.Phase == stopCatching:
		st.Lacking = seen.lacking
	}
	return event
}

// observeStop asks the servers of a stop, and the primary about them.
func (s *Server) observeStop(ctx context.Context, name string, st *plannedStop) (stopSeen, error) {
	seen := stopSeen{up: map[string]string{}}
	sc, err := s.siteContext(ctx, name, nil)
	if err != nil {
		return seen, err
	}
	for _, n := range st.Servers {
		if _, ok := sc.c.Server(n); !ok {
			seen.gone = append(seen.gone, n)
		}
	}
	if len(seen.gone) > 0 {
		return seen, nil
	}
	facts := askFacts(ctx, sc)
	others := false
	for n, f := range facts {
		if slices.Contains(st.Servers, n) {
			seen.up[n] = f.BootID
		} else {
			others = true
		}
	}
	if len(seen.up) == 0 && !others && len(st.Servers) < len(sc.c.Servers) {
		return seen, errors.New("no server answers: the controller itself may be cut off")
	}
	allUp := len(seen.up) == len(st.Servers)
	lack := func(f string, a ...any) { seen.lacking = append(seen.lacking, fmt.Sprintf(f, a...)) }

	state, serr := sc.ex.State(ctx)
	primary := ""
	if serr == nil {
		if m, ok := state.Leader(); ok {
			primary = m.Name
		}
	}
	if serr != nil || primary == "" {
		lack("the cluster has no primary, or no database server answers")
	}
	db := false
	for _, n := range st.Servers {
		sv, _ := sc.c.Server(n)
		if sv.Has(spec.RoleEtcd) && allUp && !etcdHealthy(ctx, sc, sv) {
			lack("etcd on %s is not healthy yet", n)
		}
		if !sv.Has(spec.RoleDB) {
			continue
		}
		db = true
		if primary == n && !st.Site && st.Phase == stopReady {
			seen.notes = append(seen.notes, n+" is the primary again. Do not turn it off: press Set a new end first, which moves that role away.")
		}
		if serr != nil {
			continue
		}
		// A DR site that only replays the archive never streams.
		if m, ok := state.Member(n); !ok || !m.Healthy() && !(m.Up() && sc.c.IsStandbyCluster()) {
			why := "PostgreSQL does not run yet"
			if ok && m.State != "" {
				why = "PostgreSQL is " + m.State
			}
			lack("%s: %s", n, why)
		} else if b := m.LagBytes(); !m.IsLeader() && (b < 0 || b > readLag(sc.c)) && sc.c.IsStandbyCluster() {
			lack("%s is behind the other servers", n)
		}
	}

	// The slots of the servers are on the primary; that of a DR site is on the
	// primary of the other site.
	from, slots, archive := sc, map[string]string{}, false
	if st.Site {
		if from, err = s.siteContext(ctx, sc.c.DR.StandbyOf.Cluster, nil); err != nil {
			return seen, err
		}
		if sc.c.DR.StandbyOf.Source != spec.DRSourceArchive {
			slots["The site"] = from.c.DRSlot()
		}
		archive = sc.c.DR.StandbyOf.Archive != nil
		primary = ""
		if m, _, err := s.siteLeader(ctx, from); err == nil {
			primary = m.Name
		}
	} else if db {
		archive = sc.c.HasArchive() && !s.stopsRepo(sc.c, st.Servers)
		for _, n := range st.Servers {
			if sv, _ := sc.c.Server(n); sv.Has(spec.RoleDB) && n != primary {
				slots[n] = slotName(n)
			}
		}
	}
	rep := primaryWAL(ctx, from, primary)
	left := st.Until.Sub(s.now())
	for _, who := range sortedKeys(slots) {
		if sc.c.IsStandbyCluster() && !st.Site {
			break // the members of a DR site follow its own leader, which has no such report
		}
		r := replicaIn(rep, slots[who])
		switch {
		case r == nil && rep != nil && rep.Replicas != nil && !allUp:
			seen.notes = append(seen.notes, "The primary keeps no WAL for "+who+" any more. "+afterLimit(archive))
		case r == nil:
			lack("%s: the primary does not report it yet", who)
		case !r.Streamable:
			seen.notes = append(seen.notes, "The primary no longer has all the WAL that "+who+" needs. "+afterLimit(archive))
			lack("%s lacks WAL that the primary has removed", who)
		case !r.Streaming:
			lack("%s does not receive changes yet, %s behind", who, tune.HumanBytes(r.BehindBytes))
			if r.SecondsLeft != nil && !allUp && left > 0 && time.Duration(*r.SecondsLeft)*time.Second < left {
				seen.notes = append(seen.notes, fmt.Sprintf("Much is written: the WAL limit is reached in about %s, before the planned end. %s A higher WAL limit under Server settings avoids that.",
					humanTime(time.Duration(*r.SecondsLeft)*time.Second), afterLimit(archive)))
			}
		case r.BehindBytes > readLag(sc.c):
			lack("%s is catching up, %s behind", who, tune.HumanBytes(r.BehindBytes))
		}
	}
	if !st.Site && s.stopsRepo(sc.c, st.Servers) && allUp {
		if own := primaryWAL(ctx, sc, primary); own != nil && !own.InRecovery && (own.Archiver.Failing() || own.ReadyFiles > 10) {
			lack("%d WAL files still wait for the backup repository", own.ReadyFiles)
		}
	}
	return seen, nil
}

func afterLimit(archive bool) string {
	if archive {
		return "It reads the rest from the backup repository when it is back, which takes longer."
	}
	return "It then needs a full new copy of the database (Reinit)."
}

func (s *Server) stopsRepo(c *spec.Cluster, servers []string) bool {
	return slices.ContainsFunc(c.With(spec.RoleRepo), func(x spec.Server) bool { return slices.Contains(servers, x.Name) })
}

// askFacts returns the servers whose agent answers.
func askFacts(ctx context.Context, sc *siteCtx) map[string]agent.Facts {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out := map[string]agent.Facts{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, sv := range sc.c.Servers {
		n := sc.conn.Nodes[sv.Name]
		if n == nil {
			continue
		}
		wg.Go(func() {
			if f, err := n.Facts(ctx); err == nil {
				mu.Lock()
				out[sv.Name] = f
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return out
}

func etcdHealthy(ctx context.Context, sc *siteCtx, sv spec.Server) bool {
	if sc.conn.Probe == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	code, body, err := sc.conn.Probe.Get(ctx, fmt.Sprintf("https://%s:%d/health", sv.IP, sc.c.Network.Ports.EtcdClient))
	return err == nil && code == http.StatusOK && strings.Contains(string(body), `"health":"true"`)
}

// primaryWAL is the WAL report of a server, nil when there is none.
func primaryWAL(ctx context.Context, sc *siteCtx, name string) *agent.WALReport {
	n, ok := sc.conn.Nodes[name].(walNode)
	if !ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	r, err := n.WAL(ctx)
	if err != nil {
		return nil
	}
	return r
}

func replicaIn(r *agent.WALReport, slot string) *agent.ReplicaWAL {
	if r == nil || r.Replicas == nil {
		return nil
	}
	for i := range r.Replicas.Replicas {
		if r.Replicas.Replicas[i].Slot == slot {
			return &r.Replicas.Replicas[i]
		}
	}
	return nil
}

// humanTime rounds a time to what a person would say.
func humanTime(d time.Duration) string {
	n := func(v int, unit string) string {
		if v == 1 {
			return "1 " + unit
		}
		return fmt.Sprintf("%d %ss", v, unit)
	}
	m := int(d.Round(time.Minute) / time.Minute)
	switch {
	case m < 1:
		return "less than a minute"
	case m < 60:
		return n(m, "minute")
	case m < 48*60 && m%60 != 0 && m < 10*60:
		return n(m/60, "hour") + " " + n(m%60, "minute")
	case m < 48*60:
		return n((m+30)/60, "hour")
	}
	return n((m+12*60)/(24*60), "day")
}
