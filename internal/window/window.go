// Package window parses maintenance windows (plan §8b.4: "schedule in the
// maintenance window") such as "sun 02:00-04:00", "mon-fri 23:30-01:00" or
// "daily 03:00-04:00". Times are wall-clock times in the cluster's time zone;
// a window whose end is not after its start runs past midnight into the
// next day.
package window

import (
	"fmt"
	"strings"
	"time"
)

var dayNames = map[string]time.Weekday{
	"sun": time.Sunday, "mon": time.Monday, "tue": time.Tuesday, "wed": time.Wednesday,
	"thu": time.Thursday, "fri": time.Friday, "sat": time.Saturday,
}

// Window is one recurring maintenance window.
type Window struct {
	Days       [7]bool // the weekday the window starts on
	Start, End int     // minutes after midnight
	text       string
}

func (w Window) String() string { return w.text }

// Duration is the window's length.
func (w Window) Duration() time.Duration {
	d := w.End - w.Start
	if d <= 0 {
		d += 24 * 60
	}
	return time.Duration(d) * time.Minute
}

func clock(s string) (int, error) {
	t, err := time.Parse("15:04", s)
	if err != nil {
		return 0, fmt.Errorf("%q is not a HH:MM time", s)
	}
	return t.Hour()*60 + t.Minute(), nil
}

// Parse reads one window.
func Parse(s string) (Window, error) {
	w := Window{text: strings.TrimSpace(s)}
	f := strings.Fields(strings.ToLower(s))
	if len(f) != 2 {
		return w, fmt.Errorf("window %q: want \"<days> HH:MM-HH:MM\"", s)
	}
	switch f[0] {
	case "daily", "*":
		for i := range w.Days {
			w.Days[i] = true
		}
	default:
		for _, part := range strings.Split(f[0], ",") {
			a, b, isRange := strings.Cut(part, "-")
			da, ok := dayNames[a]
			if !ok {
				return w, fmt.Errorf("window %q: unknown day %q", s, a)
			}
			if !isRange {
				w.Days[da] = true
				continue
			}
			db, ok := dayNames[b]
			if !ok {
				return w, fmt.Errorf("window %q: unknown day %q", s, b)
			}
			for d := da; ; d = (d + 1) % 7 {
				w.Days[d] = true
				if d == db {
					break
				}
			}
		}
	}
	a, b, ok := strings.Cut(f[1], "-")
	if !ok {
		return w, fmt.Errorf("window %q: want HH:MM-HH:MM", s)
	}
	var err error
	if w.Start, err = clock(a); err != nil {
		return w, fmt.Errorf("window %q: %w", s, err)
	}
	if w.End, err = clock(b); err != nil {
		return w, fmt.Errorf("window %q: %w", s, err)
	}
	if w.Start == w.End {
		return w, fmt.Errorf("window %q is empty", s)
	}
	return w, nil
}

// ParseAll reads a list of windows.
func ParseAll(l []string) ([]Window, error) {
	out := make([]Window, 0, len(l))
	for _, s := range l {
		w, err := Parse(s)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, nil
}

// occurrence returns the window that starts on the calendar day of t (in loc),
// if the window runs on that weekday.
func (w Window) occurrence(day time.Time) (start, end time.Time, ok bool) {
	if !w.Days[day.Weekday()] {
		return
	}
	y, m, d := day.Date()
	start = time.Date(y, m, d, w.Start/60, w.Start%60, 0, 0, day.Location())
	return start, start.Add(w.Duration()), true
}

// Open reports whether t falls inside one of the windows and, if so, when
// that window closes.
func Open(ws []Window, t time.Time, loc *time.Location) (bool, time.Time) {
	t = t.In(loc)
	for _, w := range ws {
		// A window that started yesterday may still be open.
		for _, day := range []time.Time{t.AddDate(0, 0, -1), t} {
			if s, e, ok := w.occurrence(day); ok && !t.Before(s) && t.Before(e) {
				return true, e
			}
		}
	}
	return false, time.Time{}
}

// Next returns the start of the next window at or after t (t itself when a
// window is open), and false when there are no windows.
func Next(ws []Window, t time.Time, loc *time.Location) (time.Time, bool) {
	if open, _ := Open(ws, t, loc); open {
		return t, true
	}
	t = t.In(loc)
	var best time.Time
	for _, w := range ws {
		for i := 0; i <= 7; i++ {
			if s, _, ok := w.occurrence(t.AddDate(0, 0, i)); ok && !s.Before(t) {
				if best.IsZero() || s.Before(best) {
					best = s
				}
				break
			}
		}
	}
	return best, !best.IsZero()
}
