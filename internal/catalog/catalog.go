// Package catalog is the PostgreSQL parameter catalog of plan §8b.2: the
// pg_settings output of the exact image, enriched with PGForge metadata
// (help text, scopes, locked/managed, danger level). The UI builds its
// parameter editor from it and every change is type/range checked here first.
package catalog

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Setting is one row of pg_settings as dumped by pgforge-catalog-dump.
type Setting struct {
	Name      string   `json:"name"`
	Setting   string   `json:"setting"`
	Unit      string   `json:"unit,omitempty"`
	Category  string   `json:"category"`
	ShortDesc string   `json:"short_desc"`
	ExtraDesc string   `json:"extra_desc,omitempty"`
	Context   string   `json:"context"`
	VarType   string   `json:"vartype"`
	MinVal    string   `json:"min_val,omitempty"`
	MaxVal    string   `json:"max_val,omitempty"`
	EnumVals  []string `json:"enumvals,omitempty"`
	BootVal   string   `json:"boot_val,omitempty"`
	ResetVal  string   `json:"reset_val,omitempty"`
}

// Dump is the JSON written by images/postgres/catalog-dump.sh.
type Dump struct {
	ServerVersion    string    `json:"server_version"`
	ServerVersionNum int       `json:"server_version_num"`
	Settings         []Setting `json:"settings"`
}

// Danger levels.
const (
	DangerNone     = ""
	DangerConfirm  = "confirm"   // second confirmation
	DangerFourEyes = "four-eyes" // second approver
	DangerBlocked  = "blocked"   // never in Production
)

// Meta is PGForge's metadata for a parameter.
type Meta struct {
	Help        string   `yaml:"help,omitempty" json:"help,omitempty"`
	Scopes      []string `yaml:"scopes,omitempty" json:"scopes,omitempty"`
	Managed     bool     `yaml:"managed,omitempty" json:"managed,omitempty"`
	GlobalOnly  bool     `yaml:"global_only,omitempty" json:"global_only,omitempty"`
	Danger      string   `yaml:"danger,omitempty" json:"danger,omitempty"`
	Runbook     string   `yaml:"runbook,omitempty" json:"runbook,omitempty"`
	Recommended string   `yaml:"recommended,omitempty" json:"recommended,omitempty"`
}

// Param is a catalog entry: pg_settings data + metadata + derived apply mode.
type Param struct {
	Setting
	Meta
	Apply string `json:"apply"` // reload | restart | new-session | readonly
}

// Catalog is the full parameter catalog for one PostgreSQL major.
type Catalog struct {
	PGMajor       int              `json:"pg_major"`
	ServerVersion string           `json:"server_version"`
	Params        map[string]Param `json:"params"`
}

//go:embed metadata.yaml
var metadataYAML []byte

// Metadata returns the embedded PGForge metadata.
func Metadata() (map[string]Meta, error) {
	m := map[string]Meta{}
	if err := yaml.Unmarshal(metadataYAML, &m); err != nil {
		return nil, fmt.Errorf("catalog metadata: %w", err)
	}
	return m, nil
}

// ApplyMode derives how a change takes effect from pg_settings.context (§8b.2).
func ApplyMode(context string) string {
	switch context {
	case "postmaster":
		return "restart"
	case "internal":
		return "readonly"
	case "backend", "superuser-backend":
		return "new-session"
	default: // user, superuser, sighup
		return "reload"
	}
}

// defaultScopes from context: only user/superuser parameters can be set per database/role.
func defaultScopes(context string, globalOnly bool) []string {
	switch {
	case context == "internal":
		return nil
	case globalOnly:
		return []string{"cluster"}
	case context == "user" || context == "superuser":
		return []string{"cluster", "node", "database", "role"}
	default:
		return []string{"cluster", "node"}
	}
}

// Build merges a pg_settings dump with metadata.
func Build(d Dump, meta map[string]Meta) (*Catalog, error) {
	if d.ServerVersionNum == 0 || len(d.Settings) == 0 {
		return nil, fmt.Errorf("catalog: empty dump")
	}
	c := &Catalog{PGMajor: d.ServerVersionNum / 10000, ServerVersion: d.ServerVersion, Params: map[string]Param{}}
	for _, s := range d.Settings {
		m := meta[s.Name]
		if len(m.Scopes) == 0 {
			m.Scopes = defaultScopes(s.Context, m.GlobalOnly)
		}
		c.Params[s.Name] = Param{Setting: s, Meta: m, Apply: ApplyMode(s.Context)}
	}
	return c, nil
}

// Load reads a catalog JSON file.
func Load(path string) (*Catalog, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Catalog
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

// Save writes the catalog as stable, indented JSON.
func (c *Catalog) Save(path string) error {
	b, err := json.MarshalIndent(c, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

// Names returns parameter names, sorted.
func (c *Catalog) Names() []string {
	out := make([]string, 0, len(c.Params))
	for n := range c.Params {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Check validates a value for a parameter: existence, type, range, enum and
// unit (the first rule of plan §8b.3). It does not replace the sandbox check.
func (c *Catalog) Check(name, value string) error {
	p, ok := c.Params[name]
	if !ok {
		return fmt.Errorf("%s: unknown parameter", name)
	}
	if p.Apply == "readonly" {
		return fmt.Errorf("%s: fixed at initdb and cannot be changed", name)
	}
	v := strings.TrimSpace(value)
	switch p.VarType {
	case "bool":
		switch strings.ToLower(v) {
		case "on", "off", "true", "false", "yes", "no", "1", "0":
			return nil
		}
		return fmt.Errorf("%s: expected on/off, got %q", name, value)
	case "enum":
		for _, e := range p.EnumVals {
			if strings.EqualFold(e, v) {
				return nil
			}
		}
		return fmt.Errorf("%s: %q is not one of %s", name, value, strings.Join(p.EnumVals, ", "))
	case "integer", "real":
		n, err := toBaseUnits(v, p.Unit, p.VarType == "integer")
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if p.MinVal != "" {
			if lo, err := strconv.ParseFloat(p.MinVal, 64); err == nil && n < lo {
				return fmt.Errorf("%s: %s is below the minimum %s%s", name, value, p.MinVal, unitSuffix(p.Unit))
			}
		}
		if p.MaxVal != "" {
			if hi, err := strconv.ParseFloat(p.MaxVal, 64); err == nil && n > hi {
				return fmt.Errorf("%s: %s is above the maximum %s%s", name, value, p.MaxVal, unitSuffix(p.Unit))
			}
		}
		return nil
	default: // string
		return nil
	}
}

func unitSuffix(u string) string {
	if u == "" {
		return ""
	}
	return " " + u
}

var memMult = map[string]float64{"b": 1, "kb": 1024, "mb": 1 << 20, "gb": 1 << 30, "tb": 1 << 40}
var timeMult = map[string]float64{"us": 0.001, "ms": 1, "s": 1000, "min": 60000, "h": 3600000, "d": 86400000}

// toBaseUnits converts "64MB" into the parameter's pg_settings unit ("kB",
// "8kB", "MB", "ms", "s", "min"). A bare number is already in that unit.
func toBaseUnits(v, unit string, integer bool) (float64, error) {
	i := 0
	for i < len(v) && (v[i] >= '0' && v[i] <= '9' || v[i] == '.' || v[i] == '-' || v[i] == '+' || v[i] == 'e' && i > 0) {
		i++
	}
	num, suf := v[:i], strings.TrimSpace(v[i:])
	f, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid number %q", v)
	}
	if suf == "" {
		if integer && f != math.Trunc(f) {
			return 0, fmt.Errorf("%q must be an integer", v)
		}
		return f, nil
	}
	if unit == "" {
		return 0, fmt.Errorf("%q: this parameter takes no unit", v)
	}
	ls, lu := strings.ToLower(suf), strings.ToLower(unit)
	if m, ok := memMult[ls]; ok {
		base, ok := memBase(lu)
		if !ok {
			return 0, fmt.Errorf("%q: memory unit for a %s parameter", v, unit)
		}
		return f * m / base, nil
	}
	if m, ok := timeMult[ls]; ok {
		base, ok := timeMult[lu]
		if !ok {
			return 0, fmt.Errorf("%q: time unit for a %s parameter", v, unit)
		}
		return f * m / base, nil
	}
	return 0, fmt.Errorf("invalid unit %q", suf)
}

func memBase(u string) (float64, bool) {
	// pg_settings units look like "B", "kB", "8kB", "MB", "16MB".
	i := 0
	for i < len(u) && u[i] >= '0' && u[i] <= '9' {
		i++
	}
	mult := 1.0
	if i > 0 {
		n, _ := strconv.Atoi(u[:i])
		mult = float64(n)
	}
	m, ok := memMult[u[i:]]
	return m * mult, ok
}

// Normalize turns a value into a canonical form so a desired value can be
// compared with pg_settings.setting: numbers in the parameter's base unit,
// booleans as on/off, enums lower case, lists without spaces after commas.
// Unknown parameters fall back to a trimmed, lower-cased string.
func (c *Catalog) Normalize(name, value string) string {
	v := strings.TrimSpace(strings.Trim(strings.TrimSpace(value), `'"`))
	var p Param
	ok := false
	if c != nil {
		p, ok = c.Params[name]
	}
	if !ok {
		return normalizeList(strings.ToLower(v))
	}
	switch p.VarType {
	case "bool":
		switch strings.ToLower(v) {
		case "on", "true", "yes", "1":
			return "on"
		case "off", "false", "no", "0":
			return "off"
		}
	case "enum":
		return strings.ToLower(v)
	case "integer", "real":
		if n, err := toBaseUnits(v, p.Unit, false); err == nil {
			if p.VarType == "integer" {
				return strconv.FormatInt(int64(math.Round(n)), 10)
			}
			return strconv.FormatFloat(n, 'g', -1, 64)
		}
	}
	return normalizeList(v)
}

func normalizeList(v string) string {
	if !strings.Contains(v, ",") {
		return v
	}
	parts := strings.Split(v, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return strings.Join(parts, ",")
}
