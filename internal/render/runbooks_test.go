package render

import (
	"os"
	"regexp"
	"sort"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/docs/runbooks"
)

// TestEveryAlertHasRunbook checks that each alert of the vmalert rules (including
// the ones behind template conditions) has docs/runbooks/<alert>.md, that every
// runbook page belongs to an alert, and that the rendered rules link to the page.
func TestEveryAlertHasRunbook(t *testing.T) {
	tmpl, err := os.ReadFile("templates/vmalert-rules.yml.tmpl")
	if err != nil {
		t.Fatal(err)
	}
	alerts := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^\s*- alert: (\w+)`).FindAllSubmatch(tmpl, -1) {
		alerts[string(m[1])] = true
	}
	if len(alerts) == 0 {
		t.Fatal("no alerts found in the rules template")
	}
	for a := range alerts {
		if !runbooks.Has(a) {
			t.Errorf("alert %s has no runbook: add docs/runbooks/%s.md", a, a)
		}
	}
	for _, r := range runbooks.List() {
		if !alerts[r.Alert] {
			t.Errorf("docs/runbooks/%s.md has no alert in the rules", r.Alert)
		}
		if r.Summary == "" || r.Severity == "" {
			t.Errorf("docs/runbooks/%s.md needs a \"> summary\" line and a **Severity:** field", r.Alert)
		}
	}

	// The standard example enables every optional group (sync mode, LBs, repo).
	all, err := Cluster(example(t))
	if err != nil {
		t.Fatal(err)
	}
	f := find(all["controller"], "/app/vmalert/config/rules/"+example(t).Name+".yml")
	if f == nil {
		t.Fatal("controller has no vmalert rules")
	}
	var doc struct {
		Groups []struct {
			Rules []struct {
				Alert       string            `yaml:"alert"`
				Labels      map[string]string `yaml:"labels"`
				Annotations map[string]string `yaml:"annotations"`
			} `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err := yaml.Unmarshal(f.Content, &doc); err != nil {
		t.Fatal(err)
	}
	var rendered []string
	for _, g := range doc.Groups {
		for _, r := range g.Rules {
			rendered = append(rendered, r.Alert)
			if want := "https://10.10.0.5/runbooks/" + r.Alert; r.Annotations["runbook_url"] != want {
				t.Errorf("%s: runbook_url %q, want %q", r.Alert, r.Annotations["runbook_url"], want)
			}
			if rb := runbookSeverity(r.Alert); rb != "" && rb != r.Labels["severity"] {
				t.Errorf("%s: severity %q in the rule but %q in its runbook", r.Alert, r.Labels["severity"], rb)
			}
		}
	}
	sort.Strings(rendered)
	if len(rendered) != len(alerts) {
		t.Errorf("standard example renders %d of %d alerts: %v", len(rendered), len(alerts), rendered)
	}
}

func runbookSeverity(alert string) string {
	for _, r := range runbooks.List() {
		if r.Alert == alert {
			return r.Severity
		}
	}
	return ""
}
