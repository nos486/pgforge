package tune

import (
	"fmt"
	"strconv"
	"strings"
)

// memory units accepted by PostgreSQL (case-sensitive in PG; we accept case-insensitively).
var memUnits = map[string]int64{
	"b": 1, "kb": 1 << 10, "mb": 1 << 20, "gb": 1 << 30, "tb": 1 << 40,
}

// ParseBytes parses a PostgreSQL memory value. baseUnit is the size in bytes of a
// bare number (e.g. 8192 for shared_buffers, 1024 for work_mem).
func ParseBytes(v string, baseUnit int64) (int64, error) {
	s := strings.TrimSpace(strings.Trim(v, `"'`))
	if s == "" {
		return 0, fmt.Errorf("empty value")
	}
	i := 0
	for i < len(s) && (s[i] >= '0' && s[i] <= '9' || s[i] == '.' || s[i] == '-') {
		i++
	}
	num, unit := s[:i], strings.ToLower(strings.TrimSpace(s[i:]))
	f, err := strconv.ParseFloat(num, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid number in %q", v)
	}
	if unit == "" {
		return int64(f * float64(baseUnit)), nil
	}
	m, ok := memUnits[unit]
	if !ok {
		return 0, fmt.Errorf("invalid memory unit %q in %q", unit, v)
	}
	return int64(f * float64(m)), nil
}

// FormatBytes renders bytes in the largest exact PostgreSQL unit.
func FormatBytes(b int64) string {
	for _, u := range []struct {
		n string
		m int64
	}{{"TB", 1 << 40}, {"GB", 1 << 30}, {"MB", 1 << 20}, {"kB", 1 << 10}} {
		if b >= u.m && b%u.m == 0 {
			return fmt.Sprintf("%d%s", b/u.m, u.n)
		}
	}
	return fmt.Sprintf("%dB", b)
}

// HumanBytes renders bytes with one decimal for display.
func HumanBytes(b int64) string {
	f := float64(b)
	for _, u := range []string{"B", "kB", "MB", "GB", "TB"} {
		if f < 1024 || u == "TB" {
			if u == "B" {
				return fmt.Sprintf("%d%s", b, u)
			}
			return fmt.Sprintf("%.1f%s", f, u)
		}
		f /= 1024
	}
	return ""
}
