package spec

import (
	"reflect"
	"regexp"
	"strings"
	"unicode"
)

// Texts of a spec are printed into the configuration files of the servers, some
// of them read by root. checkTexts keeps every text on its own line and out of
// the placeholders of secrets, and the ones that are printed without quotes to
// the characters they need.

var (
	hostNameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)
	wordRE     = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	amountRE   = regexp.MustCompile(`^[0-9]+(\.[0-9]+)? ?[A-Za-z]*$`)
	periodRE   = regexp.MustCompile(`^([0-9]+(\.[0-9]+)? ?[A-Za-z]*|([0-9]+[a-z]+)+)$`) // 15s, 1h30m
)

// plainTexts are the fields that are printed without quotes, by path.
var plainTexts = map[string]*regexp.Regexp{
	"name":              hostNameRE,
	"timezone":          regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9+_/-]{0,63}$`),
	"wal_level":         wordRE,
	"servers.name":      hostNameRE,
	"servers.interface": regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@:-]{0,14}$`),

	"replication.ro_max_lag":         amountRE,
	"backup.archive_push_queue_max":  amountRE,
	"backup.stanza":                  stanzaRE,
	"backup.repo_path":               regexp.MustCompile(`^/[A-Za-z0-9._/-]+$`),
	"monitoring.scrape_interval":     periodRE,
	"etcd.auto_compaction_retention": periodRE,

	"images.registry": regexp.MustCompile(`^([A-Za-z0-9][A-Za-z0-9.-]*|\[[0-9A-Fa-f:.]+\])(:[0-9]{1,5})?(/[a-z0-9._-]+)*$`),
}

// imageRE is a reference below the registry; "" takes the default.
var imageRE = regexp.MustCompile(`^[a-z0-9][A-Za-z0-9._/@:-]*$`)

func (c *Cluster) checkTexts(add func(Severity, string, string, ...any)) {
	walkTexts(reflect.ValueOf(c).Elem(), "", func(p, s string) {
		if p == "extra_hba" || p == "extra_ident" { // people copy these lines from a file with tabs; HBA prints a space
			s = strings.ReplaceAll(s, "\t", " ")
		}
		if strings.ContainsFunc(s, unicode.IsControl) {
			add(Blocker, "text", "%s must be one line without control characters: %q", p, s)
			return
		}
		if strings.Contains(s, "{{") {
			add(Blocker, "text", "%s must not contain \"{{\", which stands for a password: %q", p, s)
			return
		}
		re := plainTexts[p]
		if re == nil && strings.HasPrefix(p, "images.") {
			re = imageRE
		}
		if s != "" && re != nil && !re.MatchString(s) {
			add(Blocker, "text", "%s has characters it cannot have: %q", p, s)
		}
	})
}

// walkTexts calls fn for every text below v with the path of its field: the
// names of the YAML file, without the position in a list.
func walkTexts(v reflect.Value, p string, fn func(path, text string)) {
	switch v.Kind() {
	case reflect.String:
		fn(p, v.String())
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			walkTexts(v.Elem(), p, fn)
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			walkTexts(v.Index(i), p, fn)
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			walkTexts(k, p, fn)
			walkTexts(v.MapIndex(k), p, fn)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			if !f.IsExported() {
				continue
			}
			name, opts, _ := strings.Cut(f.Tag.Get("yaml"), ",")
			sub := p
			if name != "" && name != "-" {
				sub = strings.TrimPrefix(p+"."+name, ".")
			} else if !strings.Contains(opts, "inline") && name != "-" {
				sub = strings.TrimPrefix(p+"."+strings.ToLower(f.Name), ".")
			}
			walkTexts(v.Field(i), sub, fn)
		}
	}
}
