package controller

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// Each page of the panel reads its own data when it is opened (READS in
// shell.js). A wrong name there would stop every page, not only its own.
func TestPanelPagesKnowTheirReads(t *testing.T) {
	read := func(f string) string {
		b, err := os.ReadFile("ui/" + f)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	index, shell := read("index.html"), read("shell.js")
	var scripts strings.Builder
	for _, m := range regexp.MustCompile(`<script src="([a-z0-9]+\.js)">`).FindAllStringSubmatch(index, -1) {
		scripts.WriteString(read(m[1]))
	}
	_, table, ok := strings.Cut(shell, "const READS = [")
	table, _, end := strings.Cut(table, "\n];")
	if !ok || !end {
		t.Fatal("no READS table in shell.js")
	}
	rows := regexp.MustCompile(`\["(\w+)", "(\w+)"(?:, "(\w+)")?\]`).FindAllStringSubmatch(table, -1)
	if len(rows) < 25 {
		t.Fatalf("%d rows", len(rows))
	}
	names := map[string]bool{}
	for _, r := range rows {
		names[r[2]] = true
		if !strings.Contains(index, `id="`+r[1]+`"`) {
			t.Errorf("no element %s in index.html", r[1])
		}
		if r[3] != "" && r[3] != "live" && r[3] != "form" {
			t.Errorf("%s: unknown kind %q", r[1], r[3])
		}
	}
	for _, list := range regexp.MustCompile(`_WATCH = \[([^\]]*)\]`).FindAllStringSubmatch(shell, -1) {
		for _, n := range strings.Split(list[1], ",") {
			names[strings.Trim(n, ` "`)] = true
		}
	}
	for n := range names {
		if !regexp.MustCompile(`(?m)^(async )?function ` + n + `\(`).MatchString(scripts.String()) {
			t.Errorf("no function %s in the scripts of the panel", n)
		}
	}
}
