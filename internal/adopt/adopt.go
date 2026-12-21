// Package adopt rebuilds a lost controller's view of a cluster from its nodes
// (plan §11.15, Adopt/Import): the desired state every agent keeps, the
// secrets found in the rendered files under /app, and the live Patroni
// configuration in the DCS. It reads only; the caller stores the result.
package adopt

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Remote reads from one node.
type Remote interface {
	// ReadFile returns os.ErrNotExist for a missing file.
	ReadFile(ctx context.Context, path string) ([]byte, error)
	// States returns the desired states the node's agent keeps.
	States(ctx context.Context) ([]agent.ControllerState, error)
	// PatroniConfig returns the dynamic configuration in the DCS (DB nodes).
	PatroniConfig(ctx context.Context) (map[string]any, error)
	Close() error
}

// Dialer connects to a node. name is the server name when known (for host key pins), else "".
type Dialer func(ctx context.Context, name, host string) (Remote, error)

// Options configures an adoption.
type Options struct {
	// Seeds are the nodes first asked for the desired state (one is enough).
	Seeds []string
	Dial  Dialer
	// Cluster selects the cluster when the seeds hold several.
	Cluster string
	// From takes the desired state from this seed instead of the newest version.
	From string
}

// Candidate is a desired state found on a node.
type Candidate struct {
	Node      string `json:"node"`
	Cluster   string `json:"cluster"`
	Version   int    `json:"version"`
	UpdatedAt string `json:"updated_at"`
	SHA256    string `json:"sha256"`
	spec      string
}

// NodeReport is what was found on one server of the adopted spec.
type NodeReport struct {
	Name    string   `json:"name"`
	IP      string   `json:"ip"`
	Error   string   `json:"error,omitempty"`
	Version int      `json:"state_version,omitempty"`
	Files   int      `json:"files"`
	Drifted []string `json:"drifted,omitempty"`
}

// DCSDiff is a PostgreSQL parameter whose DCS value differs from the spec.
type DCSDiff struct {
	Name    string `json:"name"`
	Desired string `json:"desired"`
	Live    string `json:"live"`
}

// Report is the result of an adoption.
type Report struct {
	Cluster    string       `json:"cluster"`
	Version    int          `json:"version"`
	UpdatedAt  string       `json:"updated_at"`
	Source     []string     `json:"source"`
	Candidates []Candidate  `json:"candidates"`
	Nodes      []NodeReport `json:"nodes"`
	Recovered  []string     `json:"recovered_secrets"`
	Missing    []string     `json:"missing_secrets,omitempty"`
	Conflicts  []string     `json:"conflicts,omitempty"`
	DCS        []DCSDiff    `json:"dcs_drift,omitempty"`
	DCSError   string       `json:"dcs_error,omitempty"`
	Warnings   []string     `json:"warnings,omitempty"`
	Findings   []string     `json:"findings,omitempty"`

	Spec     *spec.Cluster     `json:"-"`
	SpecText string            `json:"-"`
	Secrets  map[string]string `json:"-"`
}

// Run reads the cluster from its nodes.
func Run(ctx context.Context, o Options) (*Report, error) {
	if len(o.Seeds) == 0 || o.Dial == nil {
		return nil, errors.New("adopt: at least one seed node is required")
	}
	rep := &Report{}
	var cands []Candidate
	var seedErrs []string
	for _, h := range o.Seeds {
		r, err := o.Dial(ctx, "", h)
		if err != nil {
			seedErrs = append(seedErrs, fmt.Sprintf("%s: %v", h, err))
			continue
		}
		sts, err := r.States(ctx)
		r.Close()
		if err != nil {
			seedErrs = append(seedErrs, fmt.Sprintf("%s: %v", h, err))
			continue
		}
		for _, st := range sts {
			cands = append(cands, candidate(h, st))
		}
	}
	rep.Warnings = append(rep.Warnings, seedErrs...)
	chosen, err := choose(cands, o.Cluster, o.From)
	if err != nil {
		if len(seedErrs) > 0 {
			err = fmt.Errorf("%w (%s)", err, strings.Join(seedErrs, "; "))
		}
		return nil, err
	}
	c, text, err := parse(chosen.spec)
	if err != nil {
		return nil, fmt.Errorf("adopt: desired state from %s: %w", chosen.Node, err)
	}
	if c.Name != chosen.Cluster {
		return nil, fmt.Errorf("adopt: the state file of %q holds cluster %q", chosen.Cluster, c.Name)
	}
	rep.Cluster, rep.Version, rep.UpdatedAt, rep.Spec, rep.SpecText = c.Name, chosen.Version, chosen.UpdatedAt, c, text
	for _, f := range c.Validate() {
		rep.Findings = append(rep.Findings, f.String())
	}

	// Every server of the spec: its own copy of the state, the rendered
	// files (secrets and drift) and, on DB nodes, the DCS.
	values := map[string]map[string][]string{} // secret -> value -> files
	used := map[string]bool{}
	for _, s := range c.Servers {
		nr := NodeReport{Name: s.Name, IP: s.IP}
		files, err := render.Server(c, s)
		if err != nil {
			return nil, err
		}
		r, err := o.Dial(ctx, s.Name, s.IP)
		if err != nil {
			nr.Error = err.Error()
			rep.Nodes = append(rep.Nodes, nr)
			for _, f := range files {
				for _, n := range secretNames(f.Content) {
					used[n] = true
				}
			}
			continue
		}
		if sts, err := r.States(ctx); err == nil {
			for _, st := range sts {
				if st.Cluster == c.Name {
					nr.Version = st.Version
					cd := candidate(s.Name, st)
					if !hasCandidate(cands, cd) {
						cands = append(cands, cd)
					}
				}
			}
		}
		for _, f := range files {
			names := secretNames(f.Content)
			for _, n := range names {
				used[n] = true
			}
			live, err := r.ReadFile(ctx, f.Path)
			if errors.Is(err, os.ErrNotExist) {
				nr.Drifted = append(nr.Drifted, f.Path+" (missing)")
				continue
			}
			if err != nil {
				nr.Drifted = append(nr.Drifted, f.Path+" ("+err.Error()+")")
				continue
			}
			nr.Files++
			if len(names) == 0 {
				if !bytes.Equal(live, f.Content) {
					nr.Drifted = append(nr.Drifted, f.Path)
				}
				continue
			}
			got, ok := Extract(f.Content, live)
			if !ok {
				nr.Drifted = append(nr.Drifted, f.Path+" (secrets not readable: the file differs from the desired state)")
				continue
			}
			for n, v := range got {
				if values[n] == nil {
					values[n] = map[string][]string{}
				}
				values[n][v] = append(values[n][v], s.Name+":"+f.Path)
			}
		}
		if s.Has(spec.RoleDB) && rep.DCS == nil {
			// The first DB node that answers is enough: the DCS is shared.
			if cfg, err := r.PatroniConfig(ctx); err != nil {
				if rep.DCSError == "" {
					rep.DCSError = s.Name + ": " + err.Error()
				}
			} else {
				rep.DCSError = ""
				if rep.DCS, err = dcsDiff(c, cfg); err != nil {
					rep.DCSError = err.Error()
				}
				if rep.DCS == nil {
					rep.DCS = []DCSDiff{}
				}
			}
		}
		r.Close()
		rep.Nodes = append(rep.Nodes, nr)
	}

	rep.Secrets = map[string]string{}
	for n, vals := range values {
		best, bestN := "", -1
		var keys []string
		for v := range vals {
			keys = append(keys, v)
		}
		sort.Strings(keys)
		for _, v := range keys {
			if len(vals[v]) > bestN {
				best, bestN = v, len(vals[v])
			}
		}
		rep.Secrets[n] = best
		if len(vals) > 1 {
			var where []string
			for _, v := range keys {
				where = append(where, fmt.Sprintf("%d files (%s)", len(vals[v]), strings.Join(vals[v], ", ")))
			}
			rep.Conflicts = append(rep.Conflicts, fmt.Sprintf("secret %s has %d different values: %s; the most common one is kept", n, len(vals), strings.Join(where, " vs ")))
		}
	}
	for n := range rep.Secrets {
		rep.Recovered = append(rep.Recovered, n)
	}
	sort.Strings(rep.Recovered)
	for n := range used {
		if _, ok := rep.Secrets[n]; !ok {
			rep.Missing = append(rep.Missing, n)
		}
	}
	sort.Strings(rep.Missing)
	sort.Strings(rep.Conflicts)

	var users []string
	for _, u := range c.Users {
		if !u.NoLogin {
			users = append(users, u.Name)
		}
	}
	if len(users) > 0 {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("application user passwords (%s) live only in PostgreSQL as SCRAM verifiers and cannot be recovered; the roles keep working, and a password rotation puts them back under the controller",
			strings.Join(users, ", ")))
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].Version != cands[j].Version {
			return cands[i].Version > cands[j].Version
		}
		return cands[i].Node < cands[j].Node
	})
	rep.Candidates = cands
	for _, cd := range cands {
		if cd.Cluster == chosen.Cluster && cd.SHA256 == chosen.SHA256 {
			rep.Source = append(rep.Source, cd.Node)
		}
		if cd.Cluster == chosen.Cluster && cd.Version < chosen.Version {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s holds the older version %d", cd.Node, cd.Version))
		}
	}
	return rep, nil
}

func candidate(node string, st agent.ControllerState) Candidate {
	s := sha256.Sum256([]byte(st.Spec))
	return Candidate{Node: node, Cluster: st.Cluster, Version: st.Version, UpdatedAt: st.UpdatedAt, SHA256: hex.EncodeToString(s[:]), spec: st.Spec}
}

func hasCandidate(cs []Candidate, c Candidate) bool {
	for _, x := range cs {
		if x.Node == c.Node && x.Cluster == c.Cluster && x.SHA256 == c.SHA256 {
			return true
		}
	}
	return false
}

// choose picks the newest desired state of the cluster. Two different specs
// with the same version are a conflict that needs From.
func choose(cands []Candidate, cluster, from string) (Candidate, error) {
	names := map[string]bool{}
	for _, c := range cands {
		names[c.Cluster] = true
	}
	if len(cands) == 0 {
		return Candidate{}, errors.New("adopt: no node holds a desired state (/app/pgforge-agent/data/controller/state); the agents must run a version that keeps it")
	}
	if cluster == "" {
		if len(names) > 1 {
			var l []string
			for n := range names {
				l = append(l, n)
			}
			sort.Strings(l)
			return Candidate{}, fmt.Errorf("adopt: the nodes hold several clusters (%s); choose one with -cluster", strings.Join(l, ", "))
		}
		cluster = cands[0].Cluster
	}
	var best *Candidate
	for i := range cands {
		c := &cands[i]
		if c.Cluster != cluster {
			continue
		}
		if from != "" {
			if c.Node == from {
				return *c, nil
			}
			continue
		}
		switch {
		case best == nil || c.Version > best.Version:
			best = c
		case c.Version == best.Version && c.SHA256 != best.SHA256:
			return Candidate{}, fmt.Errorf("adopt: %s and %s hold different specs with the same version %d; choose one with -from", best.Node, c.Node, c.Version)
		}
	}
	if from != "" {
		return Candidate{}, fmt.Errorf("adopt: %s holds no desired state of cluster %q", from, cluster)
	}
	if best == nil {
		return Candidate{}, fmt.Errorf("adopt: no node holds a desired state of cluster %q", cluster)
	}
	return *best, nil
}

func parse(text string) (*spec.Cluster, string, error) {
	var c spec.Cluster
	dec := yaml.NewDecoder(strings.NewReader(text))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, "", fmt.Errorf("spec: %w", err)
	}
	c.ApplyDefaults()
	out, err := yaml.Marshal(&c)
	return &c, string(out), err
}

var secretRE = regexp.MustCompile(`\{\{ secret:([a-z0-9_]+) \}\}`)

func secretNames(b []byte) []string { return render.SecretNames(b) }

// Extract recovers the secret values from a live file by matching it against
// its rendered template, whose placeholders mark where each secret sits. It
// fails when any literal part differs (the file drifted) or a value spans
// lines; secrets are single-line.
func Extract(tmpl, live []byte) (map[string]string, bool) {
	locs := secretRE.FindAllSubmatchIndex(tmpl, -1)
	out := map[string]string{}
	pos, prev := 0, 0
	for i, l := range locs {
		lit := tmpl[prev:l[0]]
		if !bytes.HasPrefix(live[pos:], lit) {
			return nil, false
		}
		pos += len(lit)
		name := string(tmpl[l[2]:l[3]])
		end := len(tmpl)
		if i+1 < len(locs) {
			end = locs[i+1][0]
		}
		next := tmpl[l[1]:end]
		var val []byte
		switch {
		case len(next) > 0:
			j := bytes.Index(live[pos:], next)
			if j < 0 {
				return nil, false
			}
			val = live[pos : pos+j]
		case i+1 == len(locs):
			val = live[pos:]
		default:
			return nil, false // two adjacent placeholders cannot be split
		}
		if len(val) == 0 || bytes.ContainsAny(val, "\r\n") {
			return nil, false
		}
		if v, ok := out[name]; ok && v != string(val) {
			return nil, false
		}
		out[name] = string(val)
		pos += len(val)
		prev = l[1]
	}
	if !bytes.Equal(live[pos:], tmpl[prev:]) {
		return nil, false
	}
	return out, true
}

// dcsDiff compares postgresql.parameters in the DCS with the spec.
func dcsDiff(c *spec.Cluster, cfg map[string]any) ([]DCSDiff, error) {
	want, err := render.ClusterParameters(c)
	if err != nil {
		return nil, err
	}
	live := map[string]string{}
	pg, _ := cfg["postgresql"].(map[string]any)
	params, _ := pg["parameters"].(map[string]any)
	for k, v := range params {
		if v == nil {
			continue
		}
		if b, ok := v.(bool); ok {
			live[k] = map[bool]string{true: "on", false: "off"}[b]
			continue
		}
		live[k] = fmt.Sprint(v)
	}
	keys := map[string]bool{}
	for k := range want {
		keys[k] = true
	}
	for k := range live {
		keys[k] = true
	}
	var out []DCSDiff
	for k := range keys {
		w, l := want[k], live[k]
		if normalize(w) == normalize(l) {
			continue
		}
		out = append(out, DCSDiff{Name: k, Desired: w, Live: l})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func normalize(s string) string {
	s = strings.ToLower(strings.Trim(strings.TrimSpace(s), `'"`))
	switch s {
	case "true", "yes", "1":
		return "on"
	case "false", "no", "0":
		return "off"
	}
	return s
}
