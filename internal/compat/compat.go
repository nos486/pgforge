// Package compat loads and evaluates compat.yaml, the single source of truth for
// which component versions and host operating systems a PGForge release supports
// (plan §1b). Every combination not listed here is rejected by the wizard.
package compat

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// HostRule lists OS versions for one distribution.
type HostRule struct {
	OS       string   `yaml:"os" json:"os"`
	Versions []string `yaml:"versions" json:"versions"`
	Reason   string   `yaml:"reason,omitempty" json:"reason,omitempty"`
}

// Row is one supported combination of component versions.
type Row struct {
	ID          string     `yaml:"id" json:"id"`
	Postgres    string     `yaml:"postgres" json:"postgres"`
	TimescaleDB string     `yaml:"timescaledb" json:"timescaledb"`
	PostGIS     string     `yaml:"postgis" json:"postgis"`
	Patroni     string     `yaml:"patroni" json:"patroni"`
	Etcd        string     `yaml:"etcd" json:"etcd"`
	PgBouncer   string     `yaml:"pgbouncer" json:"pgbouncer"`
	PgBackRest  string     `yaml:"pgbackrest" json:"pgbackrest"`
	BaseImage   string     `yaml:"base_image" json:"base_image"`
	Arch        []string   `yaml:"arch" json:"arch"`
	Hosts       []HostRule `yaml:"hosts" json:"hosts"`
}

// PGMajor returns the PostgreSQL major version of the row ("18.7" -> 18).
func (r Row) PGMajor() int {
	maj, _ := strconv.Atoi(strings.SplitN(r.Postgres, ".", 2)[0])
	return maj
}

// File is the parsed compat.yaml.
type File struct {
	Release string     `yaml:"release" json:"release"`
	Matrix  []Row      `yaml:"matrix" json:"matrix"`
	Blocked []HostRule `yaml:"blocked" json:"blocked"`
}

// Load reads and validates a compat.yaml file.
func Load(path string) (*File, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(b)
}

// Parse parses and validates compat.yaml content.
func Parse(b []byte) (*File, error) {
	var f File
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("compat: parse: %w", err)
	}
	if err := f.Validate(); err != nil {
		return nil, err
	}
	return &f, nil
}

// Validate checks structural rules of the matrix.
func (f *File) Validate() error {
	var errs []error
	if f.Release == "" {
		errs = append(errs, errors.New("compat: release is required"))
	}
	if len(f.Matrix) == 0 {
		errs = append(errs, errors.New("compat: matrix is empty"))
	}
	seen := map[string]bool{}
	for i, r := range f.Matrix {
		where := fmt.Sprintf("compat: matrix[%d]", i)
		if r.ID == "" {
			errs = append(errs, fmt.Errorf("%s: id is required", where))
		} else if seen[r.ID] {
			errs = append(errs, fmt.Errorf("%s: duplicate id %q", where, r.ID))
		}
		seen[r.ID] = true
		for name, v := range map[string]string{
			"postgres": r.Postgres, "timescaledb": r.TimescaleDB, "postgis": r.PostGIS,
			"patroni": r.Patroni, "etcd": r.Etcd, "pgbouncer": r.PgBouncer, "base_image": r.BaseImage,
		} {
			if v == "" {
				errs = append(errs, fmt.Errorf("%s: %s is required", where, name))
			}
		}
		if r.PGMajor() < 13 {
			errs = append(errs, fmt.Errorf("%s: invalid postgres version %q", where, r.Postgres))
		}
		if len(r.Arch) == 0 {
			errs = append(errs, fmt.Errorf("%s: arch is required", where))
		}
		if len(r.Hosts) == 0 {
			errs = append(errs, fmt.Errorf("%s: hosts is required", where))
		}
	}
	return errors.Join(errs...)
}

// Find returns the matrix row for a PostgreSQL major version (first match).
func (f *File) Find(pgMajor int) (Row, bool) {
	for _, r := range f.Matrix {
		if r.PGMajor() == pgMajor {
			return r, true
		}
	}
	return Row{}, false
}

// HostCheck is the result of checking a host OS against the matrix.
type HostCheck struct {
	Supported bool   `json:"supported"`
	Reason    string `json:"reason"`
}

// CheckHost reports whether osID/version/arch is supported by row. Blocked rules
// win over matrix rules. osID uses /etc/os-release ID values (rhel, rocky,
// almalinux/alma, ubuntu).
func (f *File) CheckHost(row Row, osID, version, arch string) HostCheck {
	osID = normalizeOS(osID)
	for _, b := range f.Blocked {
		if normalizeOS(b.OS) == osID && matchAny(b.Versions, version) {
			return HostCheck{false, fmt.Sprintf("%s %s is blocked: %s", osID, version, b.Reason)}
		}
	}
	archOK := false
	for _, a := range row.Arch {
		if a == normalizeArch(arch) {
			archOK = true
		}
	}
	if !archOK {
		return HostCheck{false, fmt.Sprintf("architecture %s not supported (supported: %s)", arch, strings.Join(row.Arch, ","))}
	}
	for _, h := range row.Hosts {
		if normalizeOS(h.OS) == osID && matchAny(h.Versions, version) {
			return HostCheck{true, ""}
		}
	}
	return HostCheck{false, fmt.Sprintf("%s %s is not in the compatibility matrix %s", osID, version, row.ID)}
}

func normalizeOS(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	switch s {
	case "almalinux":
		return "alma"
	case "redhat", "rhel-server":
		return "rhel"
	}
	return s
}

func normalizeArch(s string) string {
	switch s {
	case "x86_64":
		return "amd64"
	case "aarch64":
		return "arm64"
	}
	return s
}

func matchAny(patterns []string, version string) bool {
	for _, p := range patterns {
		if MatchVersion(p, version) {
			return true
		}
	}
	return false
}

// MatchVersion matches a version against a pattern. Supported forms:
//
//	"9.*"      any version with major 9
//	"2.30.x"   any patch of 2.30
//	"8.0-8.9"  inclusive numeric range
//	"22.04"    exact (a longer version such as 22.04.3 also matches)
func MatchVersion(pattern, version string) bool {
	pattern = strings.TrimSpace(pattern)
	version = strings.TrimSpace(version)
	if pattern == "" || version == "" {
		return false
	}
	if lo, hi, ok := strings.Cut(pattern, "-"); ok {
		return cmpVersion(version, lo) >= 0 && cmpVersion(truncate(version, len(parts(hi))), hi) <= 0
	}
	pp := parts(pattern)
	vp := parts(version)
	for i, p := range pp {
		if p == "*" || p == "x" {
			return true
		}
		if i >= len(vp) || vp[i] != p {
			return false
		}
	}
	return true
}

func parts(v string) []string { return strings.Split(v, ".") }

func truncate(v string, n int) string {
	p := parts(v)
	if len(p) > n {
		p = p[:n]
	}
	return strings.Join(p, ".")
}

// cmpVersion compares dotted numeric versions; missing components count as 0.
func cmpVersion(a, b string) int {
	ap, bp := parts(a), parts(b)
	for i := 0; i < len(ap) || i < len(bp); i++ {
		var x, y int
		if i < len(ap) {
			x, _ = strconv.Atoi(ap[i])
		}
		if i < len(bp) {
			y, _ = strconv.Atoi(bp[i])
		}
		if x != y {
			if x < y {
				return -1
			}
			return 1
		}
	}
	return 0
}

// CompareVersions compares dotted numeric versions ("5.14.0-427" compares as 5.14.0).
func CompareVersions(a, b string) int {
	clean := func(v string) string {
		end := len(v)
		for i, r := range v {
			if (r < '0' || r > '9') && r != '.' {
				end = i
				break
			}
		}
		return strings.TrimSuffix(v[:end], ".")
	}
	return cmpVersion(clean(a), clean(b))
}
