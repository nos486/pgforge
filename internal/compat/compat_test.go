package compat

import (
	"os"
	"testing"
)

func TestMatchVersion(t *testing.T) {
	cases := []struct {
		p, v string
		want bool
	}{
		{"9.*", "9.4", true},
		{"9.*", "8.10", false},
		{"8.10", "8.10", true},
		{"8.10", "8.1", false},
		{"8.0-8.9", "8.1", true},
		{"8.0-8.9", "8.9", true},
		{"8.0-8.9", "8.10", false},
		{"2.30.x", "2.30.1", true},
		{"2.30.x", "2.31.0", false},
		{"22.04", "22.04", true},
		{"22.04", "24.04", false},
	}
	for _, c := range cases {
		if got := MatchVersion(c.p, c.v); got != c.want {
			t.Errorf("MatchVersion(%q,%q)=%v want %v", c.p, c.v, got, c.want)
		}
	}
}

func TestRepoCompatFile(t *testing.T) {
	b, err := os.ReadFile("../../compat.yaml")
	if err != nil {
		t.Fatal(err)
	}
	f, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := f.Find(18)
	if !ok {
		t.Fatal("PG 18 row missing")
	}
	checks := []struct {
		os, ver, arch string
		ok            bool
	}{
		{"rhel", "9.4", "x86_64", true},
		{"rhel", "8.10", "x86_64", true},
		{"rhel", "8.1", "x86_64", false},
		{"almalinux", "9.5", "x86_64", true},
		{"ubuntu", "24.04", "x86_64", true},
		{"ubuntu", "20.04", "x86_64", false},
		{"rhel", "9.4", "aarch64", false},
	}
	for _, c := range checks {
		got := f.CheckHost(row, c.os, c.ver, c.arch)
		if got.Supported != c.ok {
			t.Errorf("%s %s %s: got %+v want %v", c.os, c.ver, c.arch, got, c.ok)
		}
	}
}

func TestValidateRejectsEmpty(t *testing.T) {
	if _, err := Parse([]byte("release: x\nmatrix: []\n")); err == nil {
		t.Fatal("expected error")
	}
}
