package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/store"
)

// Jobs: operations that run in the background, one at a time per cluster.

// Job is one running or finished rollout.
type Job struct {
	ID       string               `json:"id"`
	Kind     string               `json:"kind"` // apply | config | restart
	Cluster  string               `json:"cluster"`
	Version  int                  `json:"version"`
	Actor    string               `json:"actor"`
	Reason   string               `json:"reason"`
	Started  time.Time            `json:"started"`
	Finished *time.Time           `json:"finished,omitempty"`
	Running  bool                 `json:"running"`
	Events   []orchestrator.Event `json:"events"`
	Primary  string               `json:"primary,omitempty"`
	Error    string               `json:"error,omitempty"`
	// Stoppable jobs end between two steps when asked (stopJob).
	Stoppable bool `json:"stoppable,omitempty"`
	Stopping  bool `json:"stopping,omitempty"`

	stop   chan struct{} // closed by stopJob, nil for a job that cannot stop
	byHand bool          // a person stopped it, not the end of the controller
	saved  int           // events that are in the store
}

type jobs struct {
	mu     sync.Mutex
	byID   map[string]*Job   // running ones, and the last that finished
	active map[string]string // slot (the cluster name, or finer) -> running job id
	cancel context.CancelCauseFunc
	ctx    context.Context
	wg     sync.WaitGroup
}

func (j *jobs) get(id string) (Job, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	x, ok := j.byID[id]
	if !ok {
		return Job{}, false
	}
	cp := *x
	cp.Events = append([]orchestrator.Event{}, x.Events...) // never null: the panel maps over it
	return cp, true
}

func (j *jobs) busy(cluster string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.active[cluster] != ""
}

// stoppedByHand tells whether a person stopped the operation of a cluster that
// is about to end.
func (j *jobs) stoppedByHand(cluster string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	x := j.byID[j.active[cluster]]
	return x != nil && x.byHand
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// imagesJob stands for the cluster of a job that works for none.
const imagesJob = "(images)"

// jobFunc runs in the background; emit appends to the job's event log.
type jobFunc func(ctx context.Context, emit func(orchestrator.Event)) (primary string, err error)

// errBusy means another job runs on the cluster.
type errBusy struct{ job string }

func (e errBusy) Error() string { return "another operation is already running on this cluster" }

// startJob registers a job (one per cluster at a time), audits its start and
// end, runs it in the background and answers 202 with its id.
func (s *Server) startJob(w http.ResponseWriter, r *http.Request, kind, name string, version int, reason string, run jobFunc) {
	s.startJobIn(w, r, name, kind, name, version, reason, run)
}

// startJobIn is startJob in a slot of its own: the job runs next to the
// cluster's other jobs, and only one job per slot runs at a time.
func (s *Server) startJobIn(w http.ResponseWriter, r *http.Request, slot, kind, name string, version int, reason string, run jobFunc) {
	s.startJobOn(w, r, []string{slot}, kind, name, version, reason, run)
}

// startJobOn is startJob for a job that works on more than one cluster.
func (s *Server) startJobOn(w http.ResponseWriter, r *http.Request, slots []string, kind, name string, version int, reason string, run jobFunc) {
	s.begin(w, r, jobStart{slots: slots, kind: kind, cluster: name, version: version, reason: reason, run: run})
}

// startJobStoring is startJob for a job that brings the cluster to a new
// version. store saves that version once no other job runs: a version that
// was saved for a job that cannot start looks done and is not.
func (s *Server) startJobStoring(w http.ResponseWriter, r *http.Request, kind, name, reason string, store func(context.Context) (int, error), run jobFunc) {
	s.begin(w, r, jobStart{slots: []string{name}, kind: kind, cluster: name, reason: reason, store: store, run: run})
}

func (s *Server) begin(w http.ResponseWriter, r *http.Request, j jobStart) {
	j.who = actor(r)
	job, err := s.launch(r.Context(), j)
	var busy errBusy
	switch {
	case errors.As(err, &busy) && busy.job != held:
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error(), "job": busy.job})
		return
	case errors.As(err, &busy), errors.As(err, &errSuperseded{}), errors.As(err, &errSiteChange{}), errors.As(err, &errCopied{}):
		writeErr(w, http.StatusConflict, err)
		return
	case err != nil:
		writeStoreErr(w, err)
		return
	}
	w.Header().Set("Location", "/api/v1/jobs/"+job.ID)
	writeJSON(w, http.StatusAccepted, map[string]any{"job": job.ID, "version": job.Version})
}

// jobIn returns the job running in a slot.
func (s *Server) jobIn(slot string) (id string, busy bool) {
	s.jobs.mu.Lock()
	defer s.jobs.mu.Unlock()
	id, busy = s.jobs.active[slot]
	return id, busy
}

// launchJob starts a job without an HTTP request (also used by the scheduler).
func (s *Server) launchJob(ctx context.Context, who, kind, name string, version int, reason string, run jobFunc) (string, error) {
	return s.launchJobIn(ctx, name, who, kind, name, version, reason, run)
}

// launchJobIn is launchJob with its own slot: jobs in different slots run side
// by side. Work on one table takes hours and must not block a switchover.
func (s *Server) launchJobIn(ctx context.Context, slot, who, kind, name string, version int, reason string, run jobFunc) (string, error) {
	return s.launchJobOn(ctx, []string{slot}, who, kind, name, version, reason, run)
}

type onlyWaitsKey struct{}

// onlyWaits says that the rest of a job changes nothing and may take hours or
// days, such as the copy of a database to a new replica: other operations of
// the cluster may start, and its alerts are sent again.
func onlyWaits(ctx context.Context) {
	if f, ok := ctx.Value(onlyWaitsKey{}).(func()); ok {
		f()
	}
}

// launchJobOn takes several slots: a job that works on more than one cluster
// keeps every other operation of all of them waiting.
func (s *Server) launchJobOn(ctx context.Context, slots []string, who, kind, name string, version int, reason string, run jobFunc) (string, error) {
	job, err := s.launch(ctx, jobStart{slots: slots, who: who, kind: kind, cluster: name, version: version, reason: reason, run: run})
	if err != nil {
		return "", err
	}
	return job.ID, nil
}

type jobStart struct {
	slots              []string
	who, kind, cluster string
	version            int
	reason             string
	store              func(context.Context) (version int, err error) // see startJobStoring
	run                jobFunc
}

// stoppable are the kinds a person may stop: an Apply finishes what they
// leave, or takes it back.
var stoppable = map[string]bool{"apply": true, "finish-servers": true, "node-add": true, "node-remove": true, "node-replace": true, "etcd-members": true}

func (s *Server) launch(ctx context.Context, j jobStart) (*Job, error) {
	kind, name := j.kind, j.cluster
	if err := s.refuseSuperseded(ctx, j); err != nil {
		return nil, err
	}
	if err := s.refuseSiteChange(ctx, j); err != nil {
		return nil, err
	}
	if err := s.refuseDuringUpgrade(ctx, j); err != nil {
		return nil, err
	}
	if err := s.refuseWhileCopied(ctx, j); err != nil {
		return nil, err
	}
	s.jobs.mu.Lock()
	if s.jobs.byID == nil {
		s.jobs.byID, s.jobs.active = map[string]*Job{}, map[string]string{}
	}
	if s.jobs.ctx == nil {
		s.jobs.ctx, s.jobs.cancel = context.WithCancelCause(context.Background())
	}
	base := s.jobs.ctx
	if base.Err() != nil {
		s.jobs.mu.Unlock()
		return nil, context.Cause(base)
	}
	for _, slot := range j.slots {
		if id, busy := s.jobs.active[slot]; busy {
			s.jobs.mu.Unlock()
			return nil, errBusy{id}
		}
	}
	if s.jobs.active[name] == held {
		s.jobs.mu.Unlock()
		return nil, errBusy{held}
	}
	job := &Job{ID: newID(), Kind: kind, Cluster: name, Version: j.version, Actor: j.who, Reason: j.reason, Started: time.Now().UTC(), Running: true, Events: []orchestrator.Event{}}
	if stoppable[kind] {
		job.Stoppable, job.stop = true, make(chan struct{})
		base = orchestrator.WithStop(base, job.stop)
	}
	s.jobs.byID[job.ID] = job
	for _, slot := range j.slots {
		s.jobs.active[slot] = job.ID
	}
	s.jobs.wg.Add(1)
	s.jobs.mu.Unlock()
	free := func() { // with s.jobs.mu held
		for _, slot := range j.slots {
			if s.jobs.active[slot] == job.ID {
				delete(s.jobs.active, slot)
			}
		}
	}
	version, err := j.version, error(nil)
	if name != imagesJob {
		// The caller may have read the cluster a while ago. From here on
		// nothing removes it, because the removal looks for this job.
		if _, gerr := s.Store.GetCluster(ctx, name); errors.Is(gerr, store.ErrNotFound) {
			err = fmt.Errorf("cluster %s: %w", name, gerr)
		}
	}
	if j.store != nil && err == nil {
		version, err = j.store(ctx)
	}
	s.jobs.mu.Lock()
	if err != nil {
		free()
		delete(s.jobs.byID, job.ID)
		s.jobs.mu.Unlock()
		s.jobs.wg.Done()
		return nil, err
	}
	job.Version = version
	s.jobs.mu.Unlock()
	id := *job // what does not change while the job runs

	s.keepJob(s.Store.AddJob(context.WithoutCancel(ctx), store.Job{ID: id.ID, Kind: kind, Cluster: name, Version: id.Version, Actor: id.Actor, Reason: id.Reason, Started: id.Started}))
	_ = s.Store.Audit(ctx, id.Actor, kind+".start", name, fmt.Sprintf("version %d, job %s: %s", id.Version, id.ID, id.Reason))
	emit := func(e orchestrator.Event) {
		if e.Time.IsZero() {
			e.Time = time.Now().UTC()
		}
		s.jobs.mu.Lock()
		job.Events = append(job.Events, e)
		s.jobs.mu.Unlock()
	}
	go func() {
		defer s.jobs.wg.Done()
		var stored storedVersions
		unmute := func() {}
		if !quietJob(kind) {
			unmute = sync.OnceFunc(s.jobSilence(name, kind, id.Actor))
		}
		onlyWaits := func() {
			unmute()
			s.jobs.mu.Lock()
			free()
			s.jobs.mu.Unlock()
		}
		jctx := context.WithValue(base, onlyWaitsKey{}, onlyWaits)
		done := s.saveJobEvents(job)
		primary, err := s.runJob(context.WithValue(jctx, storedKey{}, &stored), id, j.run, emit)
		if err != nil && base.Err() != nil {
			err = fmt.Errorf("%w: %w", context.Cause(base), err)
		}
		unmute()
		done()
		result := "ok"
		if err != nil {
			result = "failed: " + err.Error()
		}
		_ = s.Store.Audit(context.Background(), id.Actor, kind+".finish", name, fmt.Sprintf("job %s: %s", id.ID, result))
		now := time.Now().UTC()
		// Record the annotation before the job shows as finished.
		s.recordApply(id, now, err)
		if err == nil {
			s.linkApplied(stored)
		}
		s.jobs.mu.Lock()
		job.Running, job.Finished, job.Primary = false, &now, primary
		if err != nil {
			job.Error = err.Error()
		}
		failure := job.Error
		free()
		s.dropOldJobs()
		s.jobs.mu.Unlock()
		s.keepJob(s.Store.FinishJob(context.Background(), id.ID, now, primary, failure))
		s.keepJob(s.Store.PruneJobs(context.Background(), keptJobs))
		if s.Log != nil {
			s.Log.Info("job finished", "kind", kind, "cluster", name, "job", id.ID, "result", result)
		}
	}()
	return &id, nil
}

// runJob turns a panic into a failed job: the controller and its other jobs go on.
func (s *Server) runJob(ctx context.Context, j Job, run jobFunc, emit func(orchestrator.Event)) (primary string, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("internal error, please report it: %v", p)
			if s.Log != nil {
				s.Log.Error("a job panicked", "kind", j.Kind, "job", j.ID, "panic", p, "stack", string(debug.Stack()))
			}
		}
	}()
	return run(ctx, emit)
}

// keptJobs is how many finished jobs of a cluster the store keeps, and
// jobsInMemory how many of all clusters stay in memory.
const keptJobs, jobsInMemory = 200, 50

func (s *Server) keepJob(err error) {
	if err != nil && s.Log != nil {
		s.Log.Warn("could not store the state of a job", "err", err)
	}
}

// dropOldJobs forgets finished jobs, which are in the store. s.jobs.mu is held.
func (s *Server) dropOldJobs() {
	var done []*Job
	for _, j := range s.jobs.byID {
		if !j.Running {
			done = append(done, j)
		}
	}
	if len(done) <= jobsInMemory {
		return
	}
	slices.SortFunc(done, func(a, b *Job) int { return a.Finished.Compare(*b.Finished) })
	for _, j := range done[:len(done)-jobsInMemory] {
		delete(s.jobs.byID, j.ID)
	}
}

// saveJobEvents stores the steps of a running job every other second until the
// returned function is called.
func (s *Server) saveJobEvents(job *Job) (done func()) {
	save := func() {
		s.jobs.mu.Lock()
		from, l := job.saved, slices.Clone(job.Events[job.saved:])
		s.jobs.mu.Unlock()
		raw := make([]json.RawMessage, len(l))
		for i, e := range l {
			raw[i], _ = json.Marshal(e)
		}
		if err := s.Store.AddJobEvents(context.Background(), job.ID, from, raw); err != nil {
			s.keepJob(err)
			return
		}
		s.jobs.mu.Lock()
		job.saved = from + len(l)
		s.jobs.mu.Unlock()
	}
	stop, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				save()
			case <-stop:
				save()
				return
			}
		}
	}()
	return func() { close(stop); <-ended }
}

// job returns a job from memory or from the store.
func (s *Server) job(ctx context.Context, id string) (Job, error) {
	if j, ok := s.jobs.get(id); ok {
		return j, nil
	}
	row, events, err := s.Store.GetJob(ctx, id)
	if err != nil {
		return Job{}, err
	}
	j := storedJob(*row)
	for _, e := range events {
		var x orchestrator.Event
		if json.Unmarshal(e, &x) == nil {
			j.Events = append(j.Events, x)
		}
	}
	return j, nil
}

func storedJob(r store.Job) Job {
	j := Job{ID: r.ID, Kind: r.Kind, Cluster: r.Cluster, Version: r.Version, Actor: r.Actor, Reason: r.Reason, Started: r.Started,
		Running: r.Finished.IsZero(), Events: []orchestrator.Event{}, Primary: r.Result, Error: r.Error}
	if !j.Running {
		j.Finished = &r.Finished
	}
	return j
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	j, err := s.job(r.Context(), r.PathValue("id"))
	if err == nil && !sees(r, j.Cluster) {
		err = store.ErrNotFound
	}
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, errors.New("no such job"))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, j)
}

// listJobs answers GET /api/v1/clusters/{name}/jobs: the operations of a
// cluster, newest first, without their steps.
func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if q := r.URL.Query().Get("limit"); q != "" {
		n, err := strconv.Atoi(q)
		if err != nil || n < 1 || n > keptJobs {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("limit must be 1 to %d", keptJobs))
			return
		}
		limit = n
	}
	rows, err := s.Store.Jobs(r.Context(), r.PathValue("name"), limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := make([]Job, 0, len(rows))
	for _, row := range rows {
		j := storedJob(row)
		if live, ok := s.jobs.get(j.ID); ok {
			j = live
			j.Events = []orchestrator.Event{}
		}
		out = append(out, j)
	}
	writeJSON(w, http.StatusOK, out)
}

// stopJob answers POST /api/v1/clusters/{name}/jobs/{job}/stop.
func (s *Server) stopJob(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	id := r.PathValue("job")
	s.jobs.mu.Lock()
	j := s.jobs.byID[id]
	var err error
	switch {
	case j == nil || j.Cluster != r.PathValue("name"):
		s.jobs.mu.Unlock()
		writeErr(w, http.StatusNotFound, errors.New("no such job"))
		return
	case !j.Running:
		err = errors.New("this operation has ended already")
	case j.stop == nil:
		err = fmt.Errorf("%s cannot be stopped from here; look at the page of what it changes", j.Kind)
	case !j.Stopping:
		j.Stopping, j.byHand = true, true
		close(j.stop)
	}
	s.jobs.mu.Unlock()
	if err != nil {
		writeErr(w, http.StatusConflict, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), j.Kind+".stop", j.Cluster, "job "+id+": "+reason)
	writeJSON(w, http.StatusOK, map[string]bool{"stopping": true})
}

// runningJobs names the operations that run now.
func (s *Server) runningJobs() []string {
	s.jobs.mu.Lock()
	defer s.jobs.mu.Unlock()
	var out []string
	for _, j := range s.jobs.byID {
		if j.Running {
			out = append(out, fmt.Sprintf("%s on %s since %s", j.Kind, j.Cluster, j.Started.Format("2006-01-02 15:04 UTC")))
		}
	}
	slices.Sort(out)
	return out
}

// EndJobs stops the operations of this controller: jobs that can stop end at
// their next step, and after wait the others are cut off. No job starts
// afterwards. What an agent was asked to do it still finishes.
func (s *Server) EndJobs(cause error, wait time.Duration) {
	s.jobs.mu.Lock()
	if s.jobs.ctx == nil {
		s.jobs.ctx, s.jobs.cancel = context.WithCancelCause(context.Background())
	}
	for _, j := range s.jobs.byID {
		if j.Running && j.stop != nil && !j.Stopping {
			j.Stopping = true
			close(j.stop)
		}
	}
	cancel := s.jobs.cancel
	s.jobs.mu.Unlock()
	ended := make(chan struct{})
	go func() { s.jobs.wg.Wait(); close(ended) }()
	select {
	case <-ended:
	case <-time.After(wait):
	}
	cancel(cause)
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
	}
}

// CloseInterruptedJobs ends, in the store, the jobs that a previous process of
// the controller left running. Call it once at the start.
// held says that this controller came back from a backup or took over, so
// nothing goes on by itself (HoldOperations).
func (s *Server) CloseInterruptedJobs(ctx context.Context, held bool) error {
	l, err := s.Store.UnfinishedJobs(ctx)
	if err != nil {
		return err
	}
	for _, row := range l {
		s.jobs.mu.Lock()
		_, mine := s.jobs.byID[row.ID]
		s.jobs.mu.Unlock()
		if mine {
			continue
		}
		now := time.Now().UTC()
		cause := errors.New("the controller stopped while this ran. " + afterInterruption(row.Kind, held))
		if err := s.Store.FinishJob(ctx, row.ID, now, "", cause.Error()); err != nil {
			return err
		}
		_ = s.Store.Audit(ctx, "pgforge", row.Kind+".finish", row.Cluster, "job "+row.ID+": "+cause.Error())
		s.recordApply(storedJob(row), now, cause)
	}
	return nil
}

// afterInterruption says what happens to an operation that was cut off.
func afterInterruption(kind string, held bool) string {
	switch {
	case held && kind == "finish-servers":
		return "Check the version, then press Apply to finish it"
	case held && kind != "apply" && !stoppable[kind]:
		return "Look at the page of what it changes; nothing goes on without you"
	case kind == "apply":
		return "Press Apply to finish it"
	case kind == "finish-servers", kind == "rotate", kind == "pitr-inplace", strings.HasPrefix(kind, "move."), strings.HasPrefix(kind, "upgrade-") && kind != "upgrade-rehearsal":
		return "PGForge goes on with it by itself where that is safe; its page shows how far it is"
	case kind == "upgrade":
		return "If it had begun to stop the servers, PGForge goes on with it by itself where that is safe; its page shows the step. Before that nothing was changed, and you start it again"
	case stoppable[kind]:
		return "The Overview page offers to finish the change or to take it back"
	case kind == "node-prepare":
		return "Nothing of the cluster changed; check the machine again on the Servers page and run it again"
	case kind == "backup", strings.HasPrefix(kind, "logical-"), strings.HasPrefix(kind, "table."):
		return "The server finishes what it was doing; look at the page of backups or tables"
	}
	return "Look at the page of what it changes, and start it again if it is not done"
}
