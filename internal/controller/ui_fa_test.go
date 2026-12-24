package controller

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"strings"
	"testing"
)

var faPlaceRE = regexp.MustCompile(`\{\d+\}`)

// The Persian list (ui/fa.js) is one entry a line. A place of the Persian text
// that the English one does not have would show up as {2} on the page, and
// i18n.js reads places of one digit only.
func TestPersianList(t *testing.T) {
	b, err := fs.ReadFile(uiFS, "ui/fa.js")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for i, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, `  "`) {
			continue
		}
		var e map[string]string
		if err := json.Unmarshal([]byte("{"+strings.TrimSuffix(strings.TrimSpace(line), ",")+"}"), &e); err != nil || len(e) != 1 {
			t.Errorf("line %d is not one entry: %v", i+1, err)
			continue
		}
		for en, fa := range e {
			if seen[en] {
				t.Errorf("line %d: %q is there twice", i+1, en)
			}
			seen[en] = true
			if en != strings.Join(strings.Fields(en), " ") {
				t.Errorf("line %d: %q never matches, spaces must be folded", i+1, en)
			}
			if strings.TrimSpace(fa) == "" {
				t.Errorf("line %d: %q has no Persian text", i+1, en)
			}
			has := map[string]bool{}
			for _, p := range faPlaceRE.FindAllString(en, -1) {
				has[p] = true
				if len(p) != 3 {
					t.Errorf("line %d: %q has a place of more than one digit", i+1, en)
				}
			}
			for _, p := range faPlaceRE.FindAllString(fa, -1) {
				if !has[p] {
					t.Errorf("line %d: %q has no place %s for %q", i+1, en, p, fa)
				}
			}
		}
	}
	if len(seen) < 3000 {
		t.Fatalf("only %d entries, the format of fa.js changed", len(seen))
	}
}

// Every page and tab of the menu, and the explanation on top of each section,
// has a Persian text.
func TestPersianMenuAndHelp(t *testing.T) {
	list, err := fs.ReadFile(uiFS, "ui/fa.js")
	if err != nil {
		t.Fatal(err)
	}
	page, err := fs.ReadFile(uiFS, "ui/index.html")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, re := range []string{`data-tab="([^"]+)"`, `(?s)<a [^>]*data-nav="[^"]*"[^>]*>([^<]+)</a>`, `(?s)<p class="help">([^<]+)</p>`} {
		for _, m := range regexp.MustCompile(re).FindAllStringSubmatch(string(page), -1) {
			text := strings.NewReplacer("&amp;", "&", "&quot;", `"`, "&hellip;", "…", "&lt;", "<", "&gt;", ">", "&larr;", "←").Replace(strings.Join(strings.Fields(m[1]), " "))
			key, _ := json.Marshal(text)
			key = []byte(strings.NewReplacer(`\u0026`, "&", `\u003c`, "<", `\u003e`, ">").Replace(string(key)))
			n++
			if !strings.Contains(string(list), "\n  "+string(key)+": ") {
				t.Errorf("no Persian text in fa.js for %q", text)
			}
		}
	}
	if n < 60 {
		t.Fatalf("only %d texts found, the markup of index.html changed", n)
	}
}

// The reasons on the review step of the setup are written in setup.go; the
// panel translates them, so every one needs its Persian text.
func TestPersianSetupNotes(t *testing.T) {
	list, err := fs.ReadFile(uiFS, "ui/fa.js")
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile("setup.go")
	if err != nil {
		t.Fatal(err)
	}
	more, err := os.ReadFile("setupinuse.go")
	if err != nil {
		t.Fatal(err)
	}
	src = append(src, more...)
	notes := regexp.MustCompile(`\bnote\(("(?:[^"\\]|\\.)*")`).FindAllStringSubmatch(string(src), -1)
	if len(notes) < 15 {
		t.Fatalf("only %d notes found, setup.go changed", len(notes))
	}
	for _, m := range notes {
		n := -1
		key := regexp.MustCompile(`%[sd]`).ReplaceAllStringFunc(m[1], func(string) string { n++; return fmt.Sprintf("{%d}", n) })
		if !strings.Contains(string(list), "\n  "+key+": ") {
			t.Errorf("no Persian text in fa.js for %s", key)
		}
	}
}

// A sealed controller serves its unlock page with the same look and language.
func TestSealedFilesExist(t *testing.T) {
	for _, name := range sealedFiles {
		if _, err := fs.Stat(uiFS, "ui"+name); err != nil {
			t.Error(err)
		}
	}
}
