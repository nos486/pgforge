package main

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/store"
)

// The one-file installation runs the same services as install.sh.
func TestDockerKitServices(t *testing.T) {
	load := func(p string) map[string]map[string]any {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var f struct {
			Name     string                    `yaml:"name"`
			Services map[string]map[string]any `yaml:"services"`
		}
		if err := yaml.Unmarshal(b, &f); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if f.Name != "pgforge" {
			t.Fatalf("%s: project %q", p, f.Name)
		}
		return f.Services
	}
	tag := regexp.MustCompile(`:[^:]*$`)
	std, kit := load("../../deploy/controller/docker-compose.yml"), load("../../deploy/docker/docker-compose.yml")
	for name, k := range kit {
		if k["image"] == nil || !strings.HasSuffix(k["image"].(string), ":@VERSION@") {
			t.Errorf("%s: image %v must carry the version, so that an old version can be started again", name, k["image"])
		}
	}
	for _, name := range []string{"setup", "images"} {
		if kit[name]["restart"] != "no" {
			t.Errorf("%s must not start again by itself", name)
		}
		delete(kit, name)
	}
	if len(std) != len(kit) {
		t.Fatalf("%d services, want %d", len(kit), len(std))
	}
	for name, s := range std {
		k := kit[name]
		if k == nil {
			t.Errorf("%s is missing in deploy/docker", name)
			continue
		}
		if a, b := tag.ReplaceAllString(filepath.Base(s["image"].(string)), ""), tag.ReplaceAllString(filepath.Base(k["image"].(string)), ""); a[:4] != b[:4] {
			t.Errorf("%s: image %s, want %s", name, b, a)
		}
		// What differs on purpose.
		for _, m := range []map[string]any{s, k} {
			delete(m, "image")
			delete(m, "pull_policy")
			delete(m, "depends_on")
			if name == "pgforge" {
				delete(m, "environment")
				m["command"] = slices.DeleteFunc(m["command"].([]any), func(a any) bool {
					v := a.(string)
					return strings.HasSuffix(v, ":443") || strings.HasSuffix(v, ":5000") || strings.Contains(v, "address")
				})
				m["volumes"] = slices.DeleteFunc(m["volumes"].([]any), func(a any) bool { return strings.Contains(a.(string), "/host") })
			}
		}
		if !reflect.DeepEqual(s, k) {
			t.Errorf("%s differs:\n controller %v\n docker     %v", name, s, k)
		}
	}
}

func TestServerAddress(t *testing.T) {
	p := filepath.Join(t.TempDir(), "address")
	os.WriteFile(p, []byte("10.0.0.5,panel.example.com\n"), 0o644)
	ip, names, err := serverAddress(p)
	if err != nil || ip != "10.0.0.5" || !slices.Equal(names, []string{"10.0.0.5", "panel.example.com"}) {
		t.Fatal(ip, names, err)
	}
	if a, b := onAddress(":5000", ip), onAddress("127.0.0.1:5000", ip); a != "10.0.0.5:5000" || b != "127.0.0.1:5000" {
		t.Fatal(a, b)
	}
	os.WriteFile(p, []byte("panel.example.com\n"), 0o644)
	if _, _, err := serverAddress(p); err == nil {
		t.Fatal("a name was taken as the address")
	}
	if ip, _, err := serverAddress(""); ip != "" || err != nil {
		t.Fatal(ip, err)
	}
}

func TestPickCopy(t *testing.T) {
	all := []store.UpdateCopy{{Version: "2"}, {Version: "1"}, {Version: "0"}}
	if c := pickCopy(all, "2", ""); c == nil || c.Version != "1" {
		t.Fatal(c)
	}
	if c := pickCopy(all, "3", "0"); c == nil || c.Version != "0" {
		t.Fatal(c)
	}
	if c := pickCopy(all, "3", "9"); c != nil {
		t.Fatal(c)
	}
}
