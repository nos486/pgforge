package render

import (
	"bytes"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgfort/internal/spec"
)

// thresholdRE finds the number at the end of a rule: "... > 0.85" or
// "... > 64 * 1024 * 1024", also in front of "unless on ()". Rules that compare states (== 0) or end in
// something else have no threshold to change.
var thresholdRE = regexp.MustCompile(`([<>]=?) (\d[\d.]*(?: \* \d[\d.]*)*)(\) unless on \(\) .*)?$`)

var promDuration = regexp.MustCompile(`^([1-9][0-9]*(s|m|h|d))+$`)

// AlertRule is one rule as rendered for a cluster.
type AlertRule struct {
	Name      string   `json:"name"`
	Severity  string   `json:"severity"`
	For       string   `json:"for,omitempty"`
	Threshold *float64 `json:"threshold,omitempty"` // nil: it cannot be changed
	Expr      string   `json:"expr"`
}

type rulesDoc struct {
	Groups []*ruleGroup `yaml:"groups"`
}

type ruleGroup struct {
	Name     string  `yaml:"name"`
	Interval string  `yaml:"interval,omitempty"`
	Rules    []*rule `yaml:"rules"`
}

type rule struct {
	Alert       string            `yaml:"alert"`
	Expr        string            `yaml:"expr"`
	For         string            `yaml:"for,omitempty"`
	Labels      map[string]string `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations"`
}

// threshold evaluates the number at the end of a rule.
func (r *rule) threshold() (float64, bool) {
	m := thresholdRE.FindStringSubmatch(r.Expr)
	if m == nil {
		return 0, false
	}
	v := 1.0
	for _, f := range regexp.MustCompile(` \* `).Split(m[2], -1) {
		x, err := strconv.ParseFloat(f, 64)
		if err != nil {
			return 0, false
		}
		v *= x
	}
	return v, v != 0 // "more than none" is a state, not a limit
}

// AlertRules lists the rules of a cluster without its overrides.
func AlertRules(c *spec.Cluster) ([]AlertRule, error) {
	ctrl := c.With(spec.RoleController)
	if len(ctrl) == 0 {
		return nil, nil
	}
	d, err := newData(c, ctrl[0])
	if err != nil {
		return nil, err
	}
	b, err := execute("vmalert-rules.yml.tmpl", d)
	if err != nil {
		return nil, err
	}
	var doc rulesDoc
	if err := yaml.Unmarshal(b, &doc); err != nil {
		return nil, err
	}
	var out []AlertRule
	for _, g := range doc.Groups {
		for _, r := range g.Rules {
			a := AlertRule{Name: r.Alert, Severity: r.Labels["severity"], For: r.For, Expr: r.Expr}
			if v, ok := r.threshold(); ok {
				a.Threshold = &v
			}
			out = append(out, a)
		}
	}
	return out, nil
}

// overrideAlerts applies monitoring.alerts to the rendered rules.
func overrideAlerts(b []byte, over map[string]spec.AlertOverride) ([]byte, error) {
	if len(over) == 0 {
		return b, nil
	}
	var doc rulesDoc
	if err := yaml.Unmarshal(b, &doc); err != nil {
		return nil, err
	}
	for _, g := range doc.Groups {
		g.Rules = slices.DeleteFunc(g.Rules, func(r *rule) bool { return over[r.Alert].Disabled })
		for _, r := range g.Rules {
			o, ok := over[r.Alert]
			if !ok {
				continue
			}
			if o.For != "" {
				r.For = o.For
			}
			if o.Severity != "" {
				r.Labels["severity"] = o.Severity
			}
			if o.Threshold != nil {
				if _, ok := r.threshold(); !ok {
					return nil, fmt.Errorf("render: monitoring.alerts.%s has no threshold", r.Alert)
				}
				r.Expr = thresholdRE.ReplaceAllString(r.Expr, "${1} "+strconv.FormatFloat(*o.Threshold, 'f', -1, 64)+"${3}")
			}
		}
	}
	// A group without rules is an error for vmalert.
	doc.Groups = slices.DeleteFunc(doc.Groups, func(g *ruleGroup) bool { return len(g.Rules) == 0 })
	var out bytes.Buffer
	out.WriteString("# Rendered by PgFort, changed by monitoring.alerts of the cluster.\n")
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func init() { spec.CheckAlerts = checkAlerts }

func checkAlerts(c *spec.Cluster) []spec.Finding {
	over := c.Monitoring.Alerts
	if len(over) == 0 {
		return nil
	}
	rules, err := AlertRules(c)
	if err != nil {
		return nil // an incomplete cluster file: other findings say what is missing
	}
	byName := map[string]AlertRule{}
	for _, r := range rules {
		byName[r.Name] = r
	}
	var fs []spec.Finding
	bad := func(name, format string, a ...any) {
		fs = append(fs, spec.Finding{Severity: spec.Blocker, Rule: "monitoring.alerts", Message: name + ": " + fmt.Sprintf(format, a...)})
	}
	for _, name := range slices.Sorted(maps.Keys(over)) {
		o, r := over[name], byName[name]
		if r.Name == "" {
			bad(name, "this cluster has no such alert")
			continue
		}
		if o.For != "" && !promDuration.MatchString(o.For) {
			bad(name, "for must be a duration such as 30s, 10m or 2h")
		}
		if o.Severity != "" && !slices.Contains([]string{"critical", "warning", "info"}, o.Severity) {
			bad(name, "severity must be critical, warning or info")
		}
		if o.Threshold != nil && r.Threshold == nil {
			bad(name, "the rule has no threshold; for, severity and disabled can be set")
		}
		if o.Threshold != nil && *o.Threshold < 0 {
			bad(name, "the threshold must not be negative")
		}
		if o.Disabled && r.Severity == "critical" {
			fs = append(fs, spec.Finding{Severity: spec.Warning, Rule: "monitoring.alerts", Message: name + ": a critical alert is turned off"})
		}
	}
	return fs
}

func (d data) dbWhere(keep func(spec.Server) bool) []spec.Server {
	var out []spec.Server
	for _, s := range d.DB {
		if keep(s) {
			out = append(out, s)
		}
	}
	return out
}

// Weak are the database servers behind a weak network. They are expected to
// fall behind now and then, so only the alerts that need a person cover them.
func (d data) Weak() []spec.Server {
	return d.dbWhere(func(s spec.Server) bool { return s.WeakNetwork })
}

// Strong are the other database servers.
func (d data) Strong() []spec.Server {
	return d.dbWhere(func(s spec.Server) bool { return !s.WeakNetwork })
}

// StrongPool are those of Strong that share the general reads.
func (d data) StrongPool() []spec.Server {
	return d.dbWhere(func(s spec.Server) bool { return !s.WeakNetwork && s.ReadServer == nil })
}

// Steady are the servers that should never be more than a little behind. A
// read server may be: a long query there holds the changes back.
func (d data) Steady() []spec.Server { return d.StrongPool() }

// Promotable are the database servers that may take over as primary.
func (d data) Promotable() []spec.Server {
	return d.dbWhere(func(s spec.Server) bool { return s.Promotable() })
}
