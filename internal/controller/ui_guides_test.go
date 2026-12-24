package controller

import (
	"encoding/json"
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// A how-to guide exists in both languages with the same pictures and the same
// numbers in them, every picture is there and used, and every bold name of a
// button or a page is one the panel shows, so that a renamed button is found.
func TestGuides(t *testing.T) {
	read := func(name string) string {
		b, err := fs.ReadFile(uiFS, "ui/"+name)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	names := map[string]map[string]bool{"en": {}, "fa": {}}
	for _, line := range strings.Split(read("fa.js"), "\n") {
		var e map[string]string
		if strings.HasPrefix(line, `  "`) && json.Unmarshal([]byte("{"+strings.TrimSuffix(strings.TrimSpace(line), ",")+"}"), &e) == nil {
			for en, fa := range e {
				names["en"][en], names["fa"][fa] = true, true
			}
		}
	}
	list := regexp.MustCompile(`(?m)^  ([a-z]+): \{ en: \["([^"]+)".*fa: \["([^"]+)"`).FindAllStringSubmatch(read("guides.js"), -1)
	if len(list) < 5 {
		t.Fatalf("only %d guides found, the format of guides.js changed", len(list))
	}
	picture := regexp.MustCompile(`(?m)^!\[[^\]]+\]\(([a-z-]+)\)$`)
	mark := regexp.MustCompile(`(?m)^- \[(\d)\]|^!\[[^\]]+\]\(([a-z-]+)\)$`)
	bold := regexp.MustCompile(`\*\*([^*]+)\*\*`)
	link := regexp.MustCompile(`\]\(#([a-z]+)\)`)
	used, known := map[string]bool{}, map[string]bool{}
	for _, g := range list {
		known[g[1]] = true
	}
	for _, g := range list {
		var marks [2][]string
		for i, lang := range []string{"en", "fa"} {
			file := "guides/" + g[1] + "." + lang + ".md"
			text := read(file)
			if !strings.HasPrefix(text, "# "+g[2+i]+"\n") {
				t.Errorf("%s: the title differs from %q in guides.js", file, g[2+i])
			}
			for _, m := range mark.FindAllStringSubmatch(text, -1) {
				marks[i] = append(marks[i], m[1]+m[2])
			}
			for _, m := range picture.FindAllStringSubmatch(text, -1) {
				p := "guides/img/" + lang + "/" + m[1] + ".webp"
				used[p] = true
				if _, err := fs.Stat(uiFS, "ui/"+p); err != nil {
					t.Errorf("%s: %v", file, err)
				}
			}
			for _, m := range link.FindAllStringSubmatch(text, -1) {
				if !known[m[1]] {
					t.Errorf("%s: no guide %q", file, m[1])
				}
			}
			for _, m := range bold.FindAllStringSubmatch(text, -1) {
				// Bold that ends in a colon or a comma is emphasis, not a name.
				if !strings.HasSuffix(m[1], ":") && !strings.HasSuffix(m[1], ",") && !strings.HasSuffix(m[1], "،") && !names[lang][m[1]] && !guideEmphasis[m[1]] {
					t.Errorf("%s: the panel has no text %q", file, m[1])
				}
			}
		}
		if !slices.Equal(marks[0], marks[1]) {
			t.Errorf("%s: pictures and numbers differ: %v and %v", g[1], marks[0], marks[1])
		}
	}
	for _, lang := range []string{"en", "fa"} {
		files, err := fs.ReadDir(uiFS, "ui/guides/img/"+lang)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			if p := "guides/img/" + lang + "/" + f.Name(); !used[p] {
				t.Errorf("%s is in no guide", p)
			}
		}
	}
}

// Bold words in the guides that are not on the panel.
var guideEmphasis = map[string]bool{
	"SSH login": true, "ورود SSH": true, "One free address": true, "یک آدرس آزاد": true,
}
