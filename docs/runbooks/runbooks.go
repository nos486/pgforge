// Package runbooks embeds the alert runbooks (one Markdown page per vmalert
// alert, plan §12) so the controller can serve them next to the panel.
package runbooks

import (
	"bufio"
	"bytes"
	"embed"
	"io/fs"
	"path"
	"regexp"
	"sort"
	"strings"
)

//go:embed *.md
var files embed.FS

// Index is the page that explains the runbooks; it is not an alert.
const Index = "README"

// Runbook is the summary of one alert page.
type Runbook struct {
	Alert    string `json:"alert"`
	Summary  string `json:"summary"`
	Severity string `json:"severity"`
}

var (
	nameRE     = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*$`)
	severityRE = regexp.MustCompile(`\*\*Severity:\*\*\s*([a-z]+)`)
)

// Get returns the Markdown of a page by alert name (or Index).
func Get(name string) ([]byte, bool) {
	if !nameRE.MatchString(name) {
		return nil, false
	}
	b, err := files.ReadFile(name + ".md")
	return b, err == nil
}

// Has reports whether an alert has a page.
func Has(alert string) bool {
	_, ok := Get(alert)
	return ok && alert != Index
}

// List returns every alert page, sorted by alert name.
func List() []Runbook {
	ents, _ := fs.ReadDir(files, ".")
	out := []Runbook{}
	for _, e := range ents {
		name := strings.TrimSuffix(e.Name(), path.Ext(e.Name()))
		if name == Index {
			continue
		}
		b, _ := files.ReadFile(e.Name())
		out = append(out, parse(name, b))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Alert < out[j].Alert })
	return out
}

// parse reads the summary (the first "> " line) and the severity
// ("**Severity:** x") of a page.
func parse(name string, b []byte) Runbook {
	r := Runbook{Alert: name}
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		line := sc.Text()
		if r.Summary == "" && strings.HasPrefix(line, "> ") {
			r.Summary = strings.TrimSpace(line[2:])
		}
		if r.Severity == "" {
			if m := severityRE.FindStringSubmatch(line); m != nil {
				r.Severity = m[1]
			}
		}
		if r.Summary != "" && r.Severity != "" {
			break
		}
	}
	return r
}
