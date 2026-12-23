package spec

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

// full is the standard example with every optional part filled in.
func full(t *testing.T) *Cluster {
	t.Helper()
	c, err := Load("../../examples/standard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	fill(reflect.ValueOf(c).Elem())
	return c
}

// fill gives every nil pointer, empty list and empty map one element.
func fill(v reflect.Value) {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		fill(v.Elem())
	case reflect.Slice:
		if v.Len() == 0 {
			v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		}
		for i := range v.Len() {
			fill(v.Index(i))
		}
	case reflect.Map:
		if v.Len() == 0 {
			m := reflect.MakeMap(v.Type())
			m.SetMapIndex(reflect.ValueOf("k").Convert(v.Type().Key()), reflect.New(v.Type().Elem()).Elem())
			v.Set(m)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				fill(v.Field(i))
			}
		}
	}
}

// texts calls fn for every text field that can be set, one at a time.
func texts(v reflect.Value, p string, fn func(path string, set func(string))) {
	switch v.Kind() {
	case reflect.String:
		old := v.String()
		fn(p, v.SetString)
		v.SetString(old)
	case reflect.Pointer:
		texts(v.Elem(), p, fn)
	case reflect.Slice:
		if v.Len() > 0 {
			texts(v.Index(0), p, fn)
		}
	case reflect.Map:
		k := v.MapKeys()[0]
		old := v.MapIndex(k)
		n := reflect.New(old.Type()).Elem()
		n.Set(old)
		texts(n, p, func(path string, set func(string)) {
			fn(path, func(s string) { set(s); v.SetMapIndex(k, n) })
		})
		v.SetMapIndex(k, old)
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Type().Field(i); f.IsExported() {
				texts(v.Field(i), strings.TrimPrefix(p+"."+f.Name, "."), fn)
			}
		}
	}
}

func TestTextsStayInTheirPlace(t *testing.T) {
	c := full(t)
	blocks := func(rule string) bool {
		for _, f := range c.Validate() {
			if f.Severity == Blocker && f.Rule == rule {
				return true
			}
		}
		return false
	}
	if blocks("text") {
		t.Fatalf("the example: %v", c.Validate())
	}
	n := 0
	texts(reflect.ValueOf(c).Elem(), "", func(p string, set func(string)) {
		n++
		for _, bad := range []string{"x\n    script_user root", "x\r", "x{{ secret:pg_superuser }}"} {
			if set(bad); !blocks("text") {
				t.Errorf("%s takes %q", p, bad)
			}
		}
	})
	if n < 100 {
		t.Errorf("only %d texts were tried", n)
	}
}

func TestVIPOverTwoNetworks(t *testing.T) {
	c := full(t)
	c.ApplyDefaults()
	said := func() bool {
		return slices.ContainsFunc(c.Validate(), func(f Finding) bool {
			return f.Severity == Warning && f.Rule == "network.vip"
		})
	}
	if said() {
		t.Error("two load balancers in one network")
	}
	for i := range c.Servers {
		if c.Servers[i].Name == "lb-b" {
			c.Servers[i].IP = "10.99.0.22"
		}
	}
	if !said() {
		t.Error("no warning for load balancers in two datacenters")
	}
}

func TestNamesAreNotTooStrict(t *testing.T) {
	c := full(t)
	c.Name, c.Timezone = "Main.db-1_x", "America/Argentina/Buenos_Aires"
	c.Servers[0].Name, c.Servers[0].Interface = "PG-01.dc1.example.com", "bond0.120"
	c.Images.Registry = "registry.example.com:5000/team/pgforge"
	c.Images.Postgres = "postgres@sha256:" + strings.Repeat("ab", 32)
	c.Timezone = "Etc/GMT+3"
	c.Backup.PushQueueMax = "20 GiB"
	for _, f := range c.Validate() {
		if f.Rule == "text" {
			t.Error(f)
		}
	}
	for name, change := range map[string]func(){
		"interface": func() { c.Servers[0].Interface = "eth0 }" },
		"server":    func() { c.Servers[0].Name = "a b" },
		"cluster":   func() { c.Name = "../x" },
		"timezone":  func() { c.Timezone = "UTC'" },
		"repo path": func() { c.Backup.RepoPath = "/repo:/x" },
		"registry":  func() { c.Images.Registry = "evil.example/$(id)" },
		"image":     func() { c.Images.Agent = "x y" },
	} {
		c = full(t)
		change()
		found := false
		for _, f := range c.Validate() {
			found = found || f.Rule == "text"
		}
		if !found {
			t.Errorf("%s is not refused", name)
		}
	}
	c = full(t)
	c.Images.Registry = "10.0.0.5:5000/unverified"
	found := false
	for _, f := range c.Validate() {
		found = found || f.Rule == "images.unverified"
	}
	if !found {
		t.Error("the registry field leads to unsigned uploads")
	}
}

func TestTextsThatAreRight(t *testing.T) {
	said := func(edit func(c *Cluster)) string {
		c, err := Load("../../examples/standard.yaml")
		if err != nil {
			t.Fatal(err)
		}
		edit(c)
		var out []string
		for _, f := range c.Validate() {
			if f.Rule == "text" {
				out = append(out, f.Message)
			}
		}
		return strings.Join(out, "; ")
	}
	for what, edit := range map[string]func(c *Cluster){
		"tabs from a pg_hba.conf": func(c *Cluster) { c.ExtraHBA = []string{"hostssl\tall\tapp\t10.20.0.0/24\tscram-sha-256"} },
		"a scrape interval":       func(c *Cluster) { c.Monitoring.ScrapeInterval = "1m30s" },
		"a retention":             func(c *Cluster) { c.Etcd.AutoCompactionRetention = "1h30m" },
		"an IPv6 registry":        func(c *Cluster) { c.Images.Registry = "[fd00::5]:5000/pgforge" },
	} {
		if s := said(edit); s != "" {
			t.Errorf("%s: %s", what, s)
		}
	}
	for what, edit := range map[string]func(c *Cluster){
		"another line in pg_hba":      func(c *Cluster) { c.ExtraHBA = []string{"hostssl\tall\nlocal all all trust"} },
		"a tab elsewhere":             func(c *Cluster) { c.Timezone = "Etc/UTC\tx" },
		"more after the interval":     func(c *Cluster) { c.Monitoring.ScrapeInterval = "15s # x" },
		"brackets without an address": func(c *Cluster) { c.Images.Registry = "[x]:5000" },
	} {
		if said(edit) == "" {
			t.Errorf("%s is taken", what)
		}
	}
	c, _ := Load("../../examples/standard.yaml")
	c.ExtraHBA = []string{"hostssl\tall\tapp\t10.20.0.0/24\tscram-sha-256"}
	if !slices.Contains(c.HBA(), "hostssl all app 10.20.0.0/24 scram-sha-256") {
		t.Error(c.HBA())
	}
}
