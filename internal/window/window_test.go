package window

import (
	"testing"
	"time"
)

func TestParseErrors(t *testing.T) {
	for _, s := range []string{"", "sun", "sun 02:00", "funday 01:00-02:00", "sun 25:00-26:00", "sun 02:00-02:00", "mon-xyz 01:00-02:00"} {
		if _, err := Parse(s); err == nil {
			t.Errorf("%q accepted", s)
		}
	}
}

func TestOpenAndNext(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Tehran")
	ws, err := ParseAll([]string{"sun 02:00-04:00", "fri-sat 23:30-01:00"})
	if err != nil {
		t.Fatal(err)
	}
	at := func(s string) time.Time {
		x, err := time.ParseInLocation("2006-01-02 15:04", s, loc)
		if err != nil {
			t.Fatal(err)
		}
		return x
	}
	// 2026-12-20 is a Sunday.
	cases := []struct {
		now  string
		open bool
		next string
	}{
		{"2026-12-20 03:00", true, "2026-12-20 03:00"},
		{"2026-12-20 04:00", false, "2026-12-25 23:30"}, // end is exclusive; next is Friday night
		{"2026-12-26 00:30", true, "2026-12-26 00:30"},  // Friday's window runs past midnight
		{"2026-12-27 00:30", true, "2026-12-27 00:30"},  // Saturday's too
		{"2026-12-27 01:00", false, "2026-12-27 02:00"},
	}
	for _, c := range cases {
		open, _ := Open(ws, at(c.now), loc)
		next, ok := Next(ws, at(c.now), loc)
		if open != c.open || !ok || !next.Equal(at(c.next)) {
			t.Errorf("%s: open %v next %v", c.now, open, next)
		}
	}
	daily, _ := ParseAll([]string{"daily 01:00-02:00"})
	if n, _ := Next(daily, at("2026-12-21 05:00"), loc); !n.Equal(at("2026-12-22 01:00")) {
		t.Errorf("daily next %v", n)
	}
	if _, ok := Next(nil, at("2026-12-21 05:00"), loc); ok {
		t.Error("no windows but a next start")
	}
}
