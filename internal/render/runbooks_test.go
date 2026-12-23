package render

import (
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/docs/runbooks"
)

// TestEveryAlertHasRunbook checks that each alert of the vmalert rules (including
// the ones behind template conditions) has docs/runbooks/<alert>.md, that every
// runbook page belongs to an alert, and that the rendered rules link to the page.
func TestEveryAlertHasRunbook(t *testing.T) {
	alerts := map[string]bool{}
	for _, name := range []string{"vmalert-rules.yml.tmpl", "vmalert-controller.yml.tmpl"} {
		tmpl, err := os.ReadFile("templates/" + name)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range regexp.MustCompile(`(?m)^\s*- alert: (\w+)`).FindAllSubmatch(tmpl, -1) {
			if alerts[string(m[1])] {
				t.Errorf("alert %s is defined twice", m[1])
			}
			alerts[string(m[1])] = true
		}
	}
	// Sent by the agents, because nothing else is left to send it.
	alerts["ControllerUnreachable"] = true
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
	var rendered []string
	for _, file := range []string{example(t).Name + ".yml", controllerRules} {
		f := find(all["controller"], "/app/vmalert/config/rules/"+file)
		if f == nil {
			t.Fatalf("controller has no vmalert rules %s", file)
		}
		var doc struct {
			Groups []struct {
				Name     string `yaml:"name"`
				Interval string `yaml:"interval"`
				Rules    []struct {
					Alert       string            `yaml:"alert"`
					Labels      map[string]string `yaml:"labels"`
					Annotations map[string]string `yaml:"annotations"`
				} `yaml:"rules"`
			} `yaml:"groups"`
		}
		if err := yaml.Unmarshal(f.Content, &doc); err != nil {
			t.Fatal(err)
		}
		for _, g := range doc.Groups {
			if g.Interval != "15s" {
				t.Errorf("group %s is evaluated every %q, want 15s", g.Name, g.Interval)
			}
			for _, r := range g.Rules {
				rendered = append(rendered, r.Alert)
				if want := "https://10.10.0.5/runbooks/" + r.Alert; r.Annotations["runbook_url"] != want {
					t.Errorf("%s: runbook_url %q, want %q", r.Alert, r.Annotations["runbook_url"], want)
				}
				if rb := runbookSeverity(r.Alert); rb != "" && rb != r.Labels["severity"] {
					t.Errorf("%s: severity %q in the rule but %q in its runbook", r.Alert, r.Labels["severity"], rb)
				}
				// The controller's own alerts go to every receiver.
				if want := map[bool]string{false: "main"}[file == controllerRules]; r.Labels["cluster"] != want {
					t.Errorf("%s: cluster label %q, want %q", r.Alert, r.Labels["cluster"], want)
				}
			}
		}
	}
	sort.Strings(rendered)
	for a := range alerts {
		if strings.HasPrefix(a, "Weak") || a == "ControllerUnreachable" {
			continue // needs a server behind a weak network; is not a rule
		}
		if !slices.Contains(rendered, a) {
			t.Errorf("the standard example does not render %s", a)
		}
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
