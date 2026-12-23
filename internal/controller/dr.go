package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// DR site and standby cluster (plan §3.2 profile DR, §11.24):
//
//	status      GET  .../dr                   role, lag (real RPO), slot, parameters, secrets, events
//	sync        POST .../dr/sync              copy parameters and shared secrets from the primary site
//	promote     POST .../dr/promote           checklist, four-eyes: the DR site becomes the primary
//	failback    POST .../dr/failback          the old primary site becomes a standby of the new one (four-eyes)
//	rebuild     POST .../dr/rebuild           re-clone a DR site from the primary site (four-eyes)
//	switchover  POST .../dr/switchover        planned switch of sites, no data loss (four-eyes)
//	drills      POST/GET .../dr/drills        DR drill with a stored report (measured RTO/RPO)
//
// Both sites are clusters of this controller, each with its own etcd. A DR
// site is never promoted automatically: two sites without a third arbiter
// cannot tell a dead site from a cut link (split-brain).

// drAgent is what the DR operations need from a database node's agent;
// *agent.Client implements it.
type drAgent interface {
	Position(ctx context.Context) (*agent.Position, error)
	SetAsideData(ctx context.Context, suffix string, discard bool) (string, error)
	DRSpace(ctx context.Context) (*agent.DRSpace, error)
	DropCopy(ctx context.Context, name string) error
	PITRStopPostgres(ctx context.Context) error
	StopForRebuild(ctx context.Context) error
}

// drRequired are the parameters PostgreSQL requires to be at least as high
// on a hot standby as on its primary, or the standby refuses to start.
var drRequired = []string{"max_connections", "max_worker_processes", "max_wal_senders",
	"max_prepared_transactions", "max_locks_per_transaction"}

// DREvent is one promotion, failback, rebuild or switchover.
type DREvent struct {
	Kind     string `json:"kind"` // promote | failback | rebuild | switchover
	At       string `json:"at"`
	Actor    string `json:"actor"`
	Reason   string `json:"reason"`
	From     string `json:"from,omitempty"` // the former primary site
	To       string `json:"to,omitempty"`   // the new primary site
	RPOBytes *int64 `json:"rpo_bytes,omitempty"`
	RPONote  string `json:"rpo_note,omitempty"`
	RTO      string `json:"rto,omitempty"`
	Job      string `json:"job,omitempty"`
}

const drEventsKept = 30

func (s *Server) drEvents(ctx context.Context, cluster string) []DREvent {
	var out []DREvent
	if v, err := s.Store.Setting(ctx, "dr/"+cluster); err == nil && v != "" {
		_ = json.Unmarshal([]byte(v), &out)
	}
	return out
}

func (s *Server) addDREvent(ctx context.Context, cluster, who string, e DREvent) {
	l := append([]DREvent{e}, s.drEvents(ctx, cluster)...)
	if len(l) > drEventsKept {
		l = l[:drEventsKept]
	}
	b, _ := json.Marshal(l)
	_ = s.Store.PutSetting(ctx, "dr/"+cluster, string(b), who)
}

// loadDRSpec reads the current version of a cluster.
func (s *Server) loadDRSpec(ctx context.Context, name string) (*spec.Cluster, int, error) {
	row, err := s.Store.GetCluster(ctx, name)
	if err != nil {
		return nil, 0, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	return c, row.Version, err
}

// drSitesOf lists the DR sites that follow a cluster.
func (s *Server) drSitesOf(ctx context.Context, primary string) []*spec.Cluster {
	rows, err := s.Store.ListClusters(ctx)
	if err != nil {
		return nil
	}
	var out []*spec.Cluster
	for _, row := range rows {
		c, _, err := s.loadDRSpec(ctx, row.Name)
		if err == nil && c.IsStandbyCluster() && c.DR.StandbyOf.Cluster == primary {
			out = append(out, c)
		}
	}
	return out
}

// resolveStandbyOf fills the standby_of block of a DR site from its primary
// site: the VIP and rw_direct port (when no host is given) and the primary
// site's repo2 as the archive source (authoritative, refreshed every time).
func resolveStandbyOf(dr, primary *spec.Cluster) {
	so := dr.DR.StandbyOf
	if so.Host == "" && so.Source == spec.DRSourceStream {
		so.Host, so.Port = primary.Network.VIP, primary.Network.Ports.RWDirect
	}
	if r := primary.Backup.Repo2; r.Enabled() {
		so.Archive = &spec.DRArchive{Stanza: primary.Backup.Stanza, Type: r.Type, Endpoint: primary.Repo2Endpoint(),
			Bucket: r.Bucket, Region: r.Region, URIStyle: r.URIStyle, Path: r.Path, Cipher: primary.Backup.CipherRequired, Gaps: primary.DR.ArchiveGaps}
	} else {
		so.Archive = nil
	}
	dr.ApplyDefaults()
}

// drFindings are the checks that need the primary site's spec.
func drFindings(dr, primary *spec.Cluster) []spec.Finding {
	var fs []spec.Finding
	add := func(sev spec.Severity, f string, a ...any) {
		fs = append(fs, spec.Finding{Severity: sev, Rule: "dr", Message: fmt.Sprintf(f, a...)})
	}
	if primary == nil {
		add(spec.Blocker, "standby_of.cluster %q is not a cluster of this controller", dr.DR.StandbyOf.Cluster)
		return fs
	}
	if primary.IsStandbyCluster() {
		add(spec.Blocker, "%s is itself a DR site; cascading DR sites are not supported", primary.Name)
	}
	if primary.PGMajor != dr.PGMajor {
		add(spec.Blocker, "PostgreSQL %d on the DR site, %d on the primary site: a standby needs the same major", dr.PGMajor, primary.PGMajor)
	}
	so := dr.DR.StandbyOf
	if so.Source == spec.DRSourceStream {
		if !primary.DR.SiteSlot {
			add(spec.Blocker, "set dr.site_slot on %s: the DR site streams from its permanent slot", primary.Name)
		} else if primary.DR.SlotName != so.SlotName {
			add(spec.Blocker, "the primary site's slot is %q, standby_of.slot_name is %q", primary.DR.SlotName, so.SlotName)
		}
		for _, sv := range dr.With(spec.RoleDB) {
			if !inNets(sv.IP, primary.DR.SiteNets) {
				add(spec.Blocker, "%s (%s) is not in dr.site_nets of %s: it cannot replicate", sv.Name, sv.IP, primary.Name)
			}
		}
	}
	if so.Source == spec.DRSourceArchive && !primary.Backup.Repo2.Enabled() {
		add(spec.Blocker, "source archive reads the primary site's repo2, and %s has none", primary.Name)
	}
	if len(dr.DR.SiteNets) == 0 {
		add(spec.Warning, "add the primary site's network to dr.site_nets: failback and a planned switchover need it in pg_hba, the firewall and the certificates")
	} else {
		for _, sv := range primary.With(spec.RoleDB) {
			if !inNets(sv.IP, dr.DR.SiteNets) {
				add(spec.Warning, "%s of the primary site (%s) is not in dr.site_nets: failback and switchover will need an Apply first", sv.Name, sv.IP)
			}
		}
	}
	for _, p := range paramDiffs(dr, primary) {
		if p.Required && p.Lower {
			add(spec.Blocker, "%s is %s on %s and %s on %s: the standby site %s needs at least the primary site's value (raise it there, or use Sync parameters)", p.Name, p.DR, dr.Name, p.Primary, primary.Name, dr.Name)
		}
	}
	return fs
}

func inNets(ip string, nets []string) bool {
	a, err := netip.ParseAddr(ip)
	if err != nil {
		return false
	}
	for _, n := range nets {
		if p, err := netip.ParsePrefix(n); err == nil && p.Contains(a) {
			return true
		}
	}
	return false
}

// ParamDiff is one parameter that differs between the sites.
type ParamDiff struct {
	Name     string `json:"name"`
	DR       string `json:"dr"`
	Primary  string `json:"primary"`
	Required bool   `json:"required"` // must be >= the primary's value
	Lower    bool   `json:"lower"`    // a required parameter is lower on the DR site
}

// paramDiffs compares the effective cluster-wide parameters of both sites.
func paramDiffs(dr, primary *spec.Cluster) []ParamDiff {
	dp, err1 := render.ClusterParameters(dr)
	pp, err2 := render.ClusterParameters(primary)
	if err1 != nil || err2 != nil {
		return nil
	}
	req := map[string]bool{}
	for _, k := range drRequired {
		req[k] = true
	}
	keys := map[string]bool{}
	for k := range dp {
		keys[k] = true
	}
	for k := range pp {
		keys[k] = true
	}
	var out []ParamDiff
	for k := range keys {
		if dp[k] == pp[k] || render.Managed[k] {
			continue
		}
		d := ParamDiff{Name: k, DR: dp[k], Primary: pp[k], Required: req[k]}
		if d.Required {
			a, e1 := strconv.ParseInt(dp[k], 10, 64)
			b, e2 := strconv.ParseInt(pp[k], 10, 64)
			d.Lower = e1 != nil || e2 != nil || a < b
		}
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Required != out[j].Required {
			return out[i].Required
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// drSecretNames are the secrets a DR site takes from its primary site.
func drSecretNames(dr *spec.Cluster, primarySecrets map[string]string) map[string]string {
	m := map[string]string{} // DR name -> primary name
	for _, n := range spec.DRSharedSecrets {
		m[n] = n
	}
	for n := range primarySecrets {
		for _, p := range spec.DRSharedSecretPrefixes {
			if strings.HasPrefix(n, p) {
				m[n] = n
			}
		}
	}
	if dr.DRArchiveEnabled() {
		m[spec.SecretDRSourceKey] = spec.SecretRepo2Key
		m[spec.SecretDRSourceKeySecret] = spec.SecretRepo2KeySecret
		if dr.DR.StandbyOf.Archive.Cipher {
			m[spec.SecretDRSourceCipher] = "pgbackrest_cipher_repo2"
		}
	}
	return m
}

// copyDRSecrets copies the shared secrets from the primary site. It
// returns the names it could not find on the primary site.
func (s *Server) copyDRSecrets(ctx context.Context, dr *spec.Cluster, primary string) ([]string, error) {
	ps, err := s.Store.Secrets(ctx, primary)
	if err != nil {
		return nil, err
	}
	var missing []string
	for to, from := range drSecretNames(dr, ps) {
		v, ok := ps[from]
		if !ok || v == "" {
			missing = append(missing, from)
			continue
		}
		if err := s.Store.PutSecret(ctx, dr.Name, to, v); err != nil {
			return nil, err
		}
	}
	sort.Strings(missing)
	return missing, nil
}

// drSecretsDiffer lists the shared secrets that differ (e.g. after a
// password rotation on the primary site).
func (s *Server) drSecretsDiffer(ctx context.Context, dr *spec.Cluster, primary string) []string {
	ps, err1 := s.Store.Secrets(ctx, primary)
	ds, err2 := s.Store.Secrets(ctx, dr.Name)
	if err1 != nil || err2 != nil {
		return []string{"unreadable"}
	}
	var out []string
	for to, from := range drSecretNames(dr, ps) {
		if ds[to] != ps[from] {
			out = append(out, to)
		}
	}
	sort.Strings(out)
	return out
}

// prepareDRSpec runs in putCluster before validation: it guards the DR
// role against plain edits, fills standby_of from the primary site and
// copies the shared secrets. It returns extra findings and the new text.
func (s *Server) prepareDRSpec(ctx context.Context, c *spec.Cluster, base int) ([]spec.Finding, string, int, error) {
	kept := ""
	if base > 0 {
		if prev, _, err := s.loadDRSpec(ctx, c.Name); err == nil {
			// PGForge's own record; a text from before a role change lacks it.
			if !slices.Equal(prev.DR.ArchiveGaps, c.DR.ArchiveGaps) || prev.DR.OwnTimeline != c.DR.OwnTimeline {
				c.DR.ArchiveGaps, c.DR.OwnTimeline = prev.DR.ArchiveGaps, prev.DR.OwnTimeline
				b, err := yaml.Marshal(c)
				if err != nil {
					return nil, "", http.StatusInternalServerError, err
				}
				kept = string(b)
			}
			was, is := prev.DR.StandbyOf, c.DR.StandbyOf
			switch {
			case was != nil && is == nil:
				return nil, "", http.StatusConflict, errors.New("removing dr.standby_of promotes the DR site: use DR site → Promote, which runs the checklist")
			case was == nil && is != nil:
				return nil, "", http.StatusConflict, errors.New("adding dr.standby_of turns a running cluster into a standby: use DR site → Failback, which rebuilds it from the other site")
			case was != nil && is != nil && was.Cluster != is.Cluster:
				return nil, "", http.StatusConflict, errors.New("standby_of.cluster cannot change on a running DR site; use Failback")
			}
		}
	}
	if !c.IsStandbyCluster() {
		return nil, kept, 0, nil
	}
	primary, _, err := s.loadDRSpec(ctx, c.DR.StandbyOf.Cluster)
	if err != nil {
		return drFindings(c, nil), kept, 0, nil
	}
	resolveStandbyOf(c, primary)
	text, err := yaml.Marshal(c)
	if err != nil {
		return nil, "", http.StatusInternalServerError, err
	}
	return drFindings(c, primary), string(text), 0, nil
}

// DRStatus is GET .../dr.
type DRStatus struct {
	Cluster string `json:"cluster"`
	Role    string `json:"role"` // primary-site | dr-site | none
	// DR site.
	StandbyOf     *spec.StandbyOf  `json:"standby_of,omitempty"`
	Primary       string           `json:"primary,omitempty"`
	StandbyLeader string           `json:"standby_leader,omitempty"`
	Members       []patroni.Member `json:"members,omitempty"`
	Lag           *DRLag           `json:"lag,omitempty"`
	LagError      string           `json:"lag_error,omitempty"`
	// LastLag is the last one that was measured, and Has what the DR site has
	// now: all there is to say while the primary site does not answer.
	LastLag       *DRLag          `json:"last_lag,omitempty"`
	Has           *agent.Position `json:"has,omitempty"`
	Params        []ParamDiff     `json:"parameters,omitempty"`
	SecretsDiffer []string        `json:"secrets_differ,omitempty"`
	Findings      []spec.Finding  `json:"findings,omitempty"`
	Checklist     []string        `json:"promote_checklist,omitempty"`
	NextDrill     string          `json:"next_drill,omitempty"`
	LastDrill     *DrillReport    `json:"last_drill,omitempty"`
	// Primary site.
	Slot     string         `json:"slot,omitempty"`
	SlotInfo *agent.WALSlot `json:"slot_info,omitempty"`
	DRSites  []string       `json:"dr_sites,omitempty"`
	Events   []DREvent      `json:"events"`
	// Replaced: a DR site took this site's place.
	Replaced *superseded `json:"replaced,omitempty"`
	// Unfinished: a role change that stopped in between.
	Unfinished *siteChange `json:"unfinished,omitempty"`
}

// DRLag is the DR site's distance to the primary site: what a promotion
// now would lose.
type DRLag struct {
	At          time.Time `json:"at"`
	PrimaryLSN  string    `json:"primary_lsn"`
	ReceiveLSN  string    `json:"receive_lsn,omitempty"`
	ReplayLSN   string    `json:"replay_lsn"`
	Bytes       int64     `json:"bytes"`        // primary - received (or replayed)
	ReplayBytes int64     `json:"replay_bytes"` // primary - replayed
	ReplayDelay string    `json:"replay_delay,omitempty"`
	WALReceiver string    `json:"wal_receiver,omitempty"`
	FromArchive bool      `json:"from_archive,omitempty"`
}

// promoteChecklist is shown before a promotion; the request must confirm it.
var promoteChecklist = []string{
	"The primary site is dead, or fenced: its PostgreSQL is stopped and cannot start again by itself (primary_site_down / primary_site_fenced, or fence_primary to stop it now).",
	"The last lag below is the real RPO: transactions the DR site has not received are lost (accept_rpo_bytes).",
	"Clients will be redirected to the DR site's VIP (DNS, connection strings, firewalls) (clients_redirect_planned).",
	"Nobody will start the old primary site's servers until Failback has turned it into a standby. If they come back with a primary, PGForge stops PostgreSQL there; writes they took after the promotion are not merged.",
}

// siteLeader returns the leader member of a site and its agent.
func (s *Server) siteLeader(ctx context.Context, sc *siteCtx) (patroni.Member, drAgent, error) {
	cl, err := sc.ex.State(ctx)
	if err != nil {
		return patroni.Member{}, nil, err
	}
	m, ok := cl.Leader()
	if !ok {
		return patroni.Member{}, nil, fmt.Errorf("%s has no leader", sc.c.Name)
	}
	ag, ok := sc.conn.Nodes[m.Name].(drAgent)
	if !ok {
		return m, nil, fmt.Errorf("the agent on %s does not support DR operations; upgrade it", m.Name)
	}
	return m, ag, nil
}

// measureLag reads both leaders' WAL positions.
func (s *Server) measureLag(ctx context.Context, dr, primary *siteCtx) (*DRLag, error) {
	_, dag, err := s.siteLeader(ctx, dr)
	if err != nil {
		return nil, err
	}
	_, pag, err := s.siteLeader(ctx, primary)
	if err != nil {
		return nil, fmt.Errorf("primary site: %w", err)
	}
	pp, err := pag.Position(ctx)
	if err != nil {
		return nil, fmt.Errorf("primary site: %w", err)
	}
	dp, err := dag.Position(ctx)
	if err != nil {
		return nil, err
	}
	return lagOf(pp, dp)
}

func lagOf(pp, dp *agent.Position) (*DRLag, error) {
	if pp.InRecovery {
		return nil, errors.New("the primary site's leader is in recovery")
	}
	cur, ok := agent.LSN(pp.CurrentLSN)
	if !ok {
		return nil, fmt.Errorf("invalid primary LSN %q", pp.CurrentLSN)
	}
	rep, ok := agent.LSN(dp.ReplayLSN)
	if !ok {
		return nil, fmt.Errorf("invalid replay LSN %q", dp.ReplayLSN)
	}
	l := &DRLag{At: pp.Now, PrimaryLSN: pp.CurrentLSN, ReceiveLSN: dp.ReceiveLSN, ReplayLSN: dp.ReplayLSN,
		ReplayBytes: diff(cur, rep), WALReceiver: dp.WALReceiver}
	l.Bytes = l.ReplayBytes
	if rcv, ok := agent.LSN(dp.ReceiveLSN); ok && rcv > rep {
		l.Bytes = diff(cur, rcv)
	}
	l.FromArchive = dp.WALReceiver == ""
	if dp.ReplayTimestamp != nil && l.ReplayBytes > 0 {
		l.ReplayDelay = dp.Now.Sub(*dp.ReplayTimestamp).Round(time.Second).String()
	}
	return l, nil
}

func diff(a, b uint64) int64 {
	if b >= a {
		return 0
	}
	return int64(a - b)
}

func (s *Server) getDR(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	c, _, err := s.loadDRSpec(ctx, r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	st := DRStatus{Cluster: c.Name, Role: "none", Events: s.drEvents(ctx, c.Name)}
	st.Replaced, _ = s.supersededBy(ctx, c.Name)
	if x, _ := s.siteChangeOf(ctx, c.Name); s.stopped(x) {
		st.Unfinished = x
	}
	if c.DR.SiteSlot {
		st.Role, st.Slot = "primary-site", c.DR.SlotName
		for _, d := range s.drSitesOf(ctx, c.Name) {
			if !sees(r, d.Name) {
				continue
			}
			st.DRSites = append(st.DRSites, d.Name)
		}
		if sc, err := s.siteContext(ctx, c.Name, nil); err == nil {
			st.SlotInfo = s.slotInfo(ctx, sc, c.DR.SlotName)
			if m, ok := s.leaderRunning(ctx, sc); ok && m.Role == "standby_leader" && st.Unfinished == nil && !s.jobs.busy(c.Name) {
				st.Findings = append(st.Findings, spec.Finding{Severity: spec.Blocker, Rule: "dr",
					Message: "PGForge has this cluster as a primary site, but Patroni runs it as a standby. If the other site is the primary, run Failback here, which stores that"})
			}
		}
	}
	if so := c.DR.StandbyOf; so != nil {
		st.Role, st.StandbyOf, st.Primary, st.Checklist = "dr-site", so, so.Cluster, promoteChecklist
		primary, _, perr := s.loadDRSpec(ctx, so.Cluster)
		if perr == nil && !sees(r, primary.Name) {
			// Its name is in this cluster's own spec; its settings are not.
		} else if perr == nil {
			st.Params = paramDiffs(c, primary)
			st.SecretsDiffer = s.drSecretsDiffer(ctx, c, primary.Name)
			st.Findings = drFindings(c, primary)
		} else {
			st.Findings = drFindings(c, nil)
		}
		if next := nextDrill(c, s.lastDrillTime(ctx, c.Name), s.now()); !next.IsZero() {
			st.NextDrill = next.Format(time.RFC3339)
		}
		if l := s.drDrills(ctx, c.Name); len(l) > 0 {
			st.LastDrill = &l[0]
		}
		if dsc, err := s.siteContext(ctx, c.Name, nil); err == nil {
			if cl, err := dsc.ex.State(ctx); err == nil {
				st.Members = cl.Members
				if m, ok := cl.Leader(); ok {
					st.StandbyLeader = m.Name
					if m.Role == "leader" && st.Unfinished == nil && !s.jobs.busy(c.Name) {
						st.Findings = append(st.Findings, spec.Finding{Severity: spec.Blocker, Rule: "dr",
							Message: "PGForge has this cluster as a DR site, but Patroni runs it as a primary. Promote stores the role it has"})
					}
				}
			}
			if perr == nil {
				if psc, err := s.siteContext(ctx, primary.Name, nil); err == nil {
					st.Lag, err = s.measureLag(ctx, dsc, psc)
					if err != nil {
						st.LagError = err.Error()
					}
				} else {
					st.LagError = err.Error()
				}
				if st.Lag == nil {
					st.LastLag = s.lastLag(ctx, c.Name)
					if _, ag, err := s.siteLeader(ctx, dsc); err == nil {
						st.Has, _ = ag.Position(ctx)
					}
				}
			}
		} else {
			st.LagError = err.Error()
		}
	}
	writeJSON(w, http.StatusOK, st)
}

// slotInfo reads a slot from the leader's WAL report.
func (s *Server) slotInfo(ctx context.Context, sc *siteCtx, slot string) *agent.WALSlot {
	m, _, err := s.siteLeader(ctx, sc)
	if err != nil {
		return nil
	}
	wa, ok := sc.conn.Nodes[m.Name].(interface {
		WAL(context.Context) (*agent.WALReport, error)
	})
	if !ok {
		return nil
	}
	rep, err := wa.WAL(ctx)
	if err != nil {
		return nil
	}
	for i := range rep.Slots {
		if rep.Slots[i].Name == slot {
			return &rep.Slots[i]
		}
	}
	return nil
}

type drSyncBody struct {
	// Parameters: "required" raises only the parameters a standby needs at
	// least as high; "all" also copies every cluster-wide parameter the
	// primary site sets; "" leaves parameters alone.
	Parameters string `json:"parameters"`
	Secrets    bool   `json:"secrets"`
}

// drSync copies parameters and shared secrets from the primary site and
// stores a new version of the DR site; Apply rolls it out.
func (s *Server) drSync(w http.ResponseWriter, r *http.Request) {
	reason, ok := requireReason(w, r)
	if !ok {
		return
	}
	var b drSyncBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ctx := r.Context()
	c, version, err := s.loadDRSpec(ctx, r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if !c.IsStandbyCluster() {
		writeErr(w, http.StatusBadRequest, errors.New("only a DR site (dr.standby_of) syncs from a primary site"))
		return
	}
	primary, _, err := s.loadDRSpec(ctx, c.DR.StandbyOf.Cluster)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out := map[string]any{}
	var changed []string
	switch b.Parameters {
	case "":
	case "required", "all":
		if c.Parameters == nil {
			c.Parameters = map[string]string{}
		}
		if b.Parameters == "all" {
			for k, v := range primary.Parameters {
				if c.Parameters[k] != v {
					c.Parameters[k] = v
					changed = append(changed, k)
				}
			}
		}
		for _, d := range paramDiffs(c, primary) {
			if d.Required && d.Lower {
				c.Parameters[d.Name] = d.Primary
				changed = append(changed, d.Name)
			}
		}
	default:
		writeErr(w, http.StatusBadRequest, errors.New(`parameters must be "", "required" or "all"`))
		return
	}
	if len(changed) > 0 {
		sort.Strings(changed)
		resolveStandbyOf(c, primary)
		if rep := s.report(r.Context(), c); rep.Blocked {
			writeJSON(w, http.StatusUnprocessableEntity, rep)
			return
		}
		text, _ := yaml.Marshal(c)
		v, err := s.Store.PutCluster(ctx, c.Name, string(text), version, actor(r), "sync parameters from "+primary.Name+": "+reason)
		if err != nil {
			writeStoreErr(w, err)
			return
		}
		out["version"], out["parameters"] = v, changed
	}
	if b.Secrets {
		missing, err := s.copyDRSecrets(ctx, c, primary.Name)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		out["secrets_missing"] = missing
		_ = s.Store.Audit(ctx, actor(r), "dr.sync-secrets", c.Name, "shared secrets copied from "+primary.Name+": "+reason)
	}
	out["next"] = "apply the DR site to roll the change out"
	writeJSON(w, http.StatusOK, out)
}
