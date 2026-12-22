// Package readiness answers one question about a cluster: can it carry
// production? It judges evidence that other parts of PGForge already
// collected (Patroni, backups, drift, drills, certificates, ...) against a
// list of checks and gives a verdict, a score and a plain list.
//
// To add a check, call Register from an init function in a file of your own.
// If it needs new evidence, add a Known field to Evidence and fill it with a
// collector in internal/controller/readiness_collect.go. A check whose
// evidence is missing must answer Unknown, never Pass.
package readiness

import (
	"fmt"
	"slices"
	"time"
)

// Status is the outcome of one check.
type Status string

const (
	Pass          Status = "pass"
	Fail          Status = "fail"
	Unknown       Status = "unknown" // the evidence could not be read; never counted as passed
	NotApplicable Status = "not_applicable"
)

// Level says how much a check matters.
type Level string

const (
	Critical  Level = "critical"  // data or service is lost without it
	Important Level = "important" // a gap that production should not have
	Advice    Level = "advice"    // better with it, a choice without it
)

var weights = map[Level]int{Critical: 10, Important: 4, Advice: 1}

func (l Level) rank() int { return slices.Index([]Level{Critical, Important, Advice}, l) }

// Areas group the checks, in display order.
const (
	AreaBackup     = "Backups"
	AreaHA         = "High availability"
	AreaDR         = "Disaster recovery"
	AreaMonitoring = "Monitoring"
	AreaCapacity   = "Capacity"
	AreaConfig     = "Configuration"
	AreaSecurity   = "Security"
	AreaController = "Controller"
)

var areas = []string{AreaBackup, AreaHA, AreaDR, AreaMonitoring, AreaCapacity, AreaConfig, AreaSecurity, AreaController}

// Fix is where the operator solves a failed check.
type Fix struct {
	// Page and Tab name a cluster page of the panel ("backups", "Backups").
	Page string `json:"page"`
	Tab  string `json:"tab,omitempty"`
	// How is what to do there, in one or two sentences.
	How string `json:"how"`
}

// Result is what a check found. Summary is one plain sentence.
type Result struct {
	Status  Status
	Summary string
}

// Check is one requirement.
type Check struct {
	ID    string
	Area  string
	Level Level
	Title string // the requirement, stated positively
	Why   string // what happens without it
	Fix   Fix
	Eval  func(*Evidence) Result
}

var registry []Check

// Register adds checks to the list. It panics on a mistake a test would
// catch: a missing text, an unknown level or area, or an id used twice.
func Register(checks ...Check) {
	for _, c := range checks {
		if c.ID == "" || c.Title == "" || c.Why == "" || c.Fix.Page == "" || c.Fix.How == "" || c.Eval == nil ||
			weights[c.Level] == 0 || !slices.Contains(areas, c.Area) {
			panic(fmt.Sprintf("readiness: incomplete check %q", c.ID))
		}
		if slices.ContainsFunc(registry, func(x Check) bool { return x.ID == c.ID }) {
			panic(fmt.Sprintf("readiness: check %q is registered twice", c.ID))
		}
		registry = append(registry, c)
	}
}

// Checks returns the registered checks.
func Checks() []Check { return slices.Clone(registry) }

// Item is one check with its outcome.
type Item struct {
	ID      string `json:"id"`
	Area    string `json:"area"`
	Level   Level  `json:"level"`
	Title   string `json:"title"`
	Status  Status `json:"status"`
	Summary string `json:"summary"`
	Why     string `json:"why"`
	Fix     Fix    `json:"fix"`
}

// Verdict sums the checks up in a word.
type Verdict string

const (
	NotReady    Verdict = "not_ready"    // a critical check failed
	NotVerified Verdict = "not_verified" // no critical failure, but a critical check could not run
	NearlyReady Verdict = "nearly_ready" // only important checks are open
	Ready       Verdict = "ready"        // every critical and important check passed
)

// Brief is the short form for lists of clusters.
type Brief struct {
	Verdict   Verdict   `json:"verdict"`
	Score     int       `json:"score"` // 0-100, weighted by level; unknown earns nothing
	Failed    int       `json:"failed"`
	Unknown   int       `json:"unknown"`
	Passed    int       `json:"passed"`
	Version   int       `json:"version"` // desired-state version that was checked
	CheckedAt time.Time `json:"checked_at"`
}

// Report is the full answer.
type Report struct {
	Cluster string `json:"cluster"`
	Brief
	Items []Item `json:"items"` // open items first, most severe first
}

// Evaluate runs every registered check on the evidence.
func Evaluate(e *Evidence) Report { return evaluate(registry, e) }

func evaluate(checks []Check, e *Evidence) Report {
	r := Report{Cluster: e.Cluster.Name, Brief: Brief{Version: e.Version, CheckedAt: e.Now.UTC()}, Items: []Item{}}
	earned, total := 0, 0
	open := map[Level]map[Status]int{Critical: {}, Important: {}, Advice: {}}
	for _, c := range checks {
		res := c.Eval(e)
		switch res.Status {
		case Pass:
			r.Passed++
			earned += weights[c.Level]
			total += weights[c.Level]
		case Fail:
			r.Failed++
			total += weights[c.Level]
		case NotApplicable:
		default: // anything else is not a proof
			res.Status = Unknown
			r.Unknown++
			total += weights[c.Level]
		}
		open[c.Level][res.Status]++
		r.Items = append(r.Items, Item{ID: c.ID, Area: c.Area, Level: c.Level, Title: c.Title,
			Status: res.Status, Summary: res.Summary, Why: c.Why, Fix: c.Fix})
	}
	if total > 0 {
		r.Score = earned * 100 / total // rounded down: 100 means everything passed
	}
	switch {
	case open[Critical][Fail] > 0:
		r.Verdict = NotReady
	case open[Critical][Unknown] > 0:
		r.Verdict = NotVerified
	case open[Important][Fail]+open[Important][Unknown] > 0:
		r.Verdict = NearlyReady
	default:
		r.Verdict = Ready
	}
	order := []Status{Fail, Unknown, Pass, NotApplicable}
	slices.SortStableFunc(r.Items, func(a, b Item) int {
		if d := slices.Index(order, a.Status) - slices.Index(order, b.Status); d != 0 {
			return d
		}
		if d := a.Level.rank() - b.Level.rank(); d != 0 {
			return d
		}
		return slices.Index(areas, a.Area) - slices.Index(areas, b.Area)
	})
	return r
}

func pass(format string, a ...any) Result { return Result{Pass, fmt.Sprintf(format, a...)} }
func fail(format string, a ...any) Result { return Result{Fail, fmt.Sprintf(format, a...)} }
func unknown(format string, a ...any) Result {
	return Result{Unknown, "Could not check: " + fmt.Sprintf(format, a...)}
}
func notApplicable(format string, a ...any) Result {
	return Result{NotApplicable, fmt.Sprintf(format, a...)}
}
