package controller

import (
	"io/fs"
	"regexp"
	"strings"
	"testing"
)

// The panel is served with Content-Security-Policy "default-src 'self'", so
// the browser ignores style attributes, <style> blocks, inline scripts and
// on* handlers without any error on the page. This test refuses them in the
// markup, and refuses script that writes a style attribute as text.
func TestPanelHasNoInlineStyleOrScript(t *testing.T) {
	html := []struct {
		what string
		re   *regexp.Regexp
	}{
		{"a style attribute (put the rule in app.css)", regexp.MustCompile(`(?i)<[^>]*\sstyle\s*=`)},
		{"a <style> block (put the rules in app.css)", regexp.MustCompile(`(?i)<style[\s>]`)},
		{"an inline <script> (put the code in a .js file)", regexp.MustCompile(`(?i)<script(\s[^>]*)?>\s*[^\s<]`)},
		{"an on* handler attribute (use addEventListener)", regexp.MustCompile(`(?i)<[^>]*\son[a-z]+\s*=\s*["']`)},
	}
	js := []struct {
		what string
		re   *regexp.Regexp
	}{
		{"setAttribute(\"style\", ...) (set element.style.<property> instead)", regexp.MustCompile(`setAttribute\(\s*["']style["']`)},
		{"style.cssText (set element.style.<property> instead)", regexp.MustCompile(`\.cssText\b`)},
	}
	err := fs.WalkDir(uiFS, "ui", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		checks := html
		switch {
		case strings.HasSuffix(path, ".html"):
		case strings.HasSuffix(path, ".js"):
			checks = js
		default:
			return nil
		}
		b, err := fs.ReadFile(uiFS, path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(b), "\n") {
			for _, c := range checks {
				if c.re.MatchString(line) {
					t.Errorf("%s:%d has %s; the panel's Content Security Policy blocks it", path, i+1, c.what)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
