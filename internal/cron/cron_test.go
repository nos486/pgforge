package cron

import (
	"testing"
	"time"
)

func TestParseAndMatch(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Tehran")
	if err != nil {
		t.Fatal(err)
	}
	sun := time.Date(2026, 12, 20, 1, 0, 0, 0, loc) // a Sunday
	mon := sun.AddDate(0, 0, 1)
	full, _ := Parse("0 1 * * 0")
	diff, _ := Parse("0 1 * * 1-6")
	if !full.Match(sun) || full.Match(mon) || diff.Match(sun) || !diff.Match(mon) {
		t.Fatal("weekly/daily split")
	}
	if full.Match(sun.Add(time.Minute)) {
		t.Fatal("minute")
	}
	seven, _ := Parse("0 1 * * 7")
	if !seven.Match(sun) {
		t.Fatal("7 is Sunday")
	}
	step, _ := Parse("*/15 * * * *")
	for _, m := range []int{0, 15, 30, 45} {
		if !step.Match(time.Date(2026, 1, 1, 3, m, 0, 0, time.UTC)) {
			t.Fatalf("step %d", m)
		}
	}
	if step.Match(time.Date(2026, 1, 1, 3, 10, 0, 0, time.UTC)) {
		t.Fatal("step 10")
	}
	either, _ := Parse("0 0 1 * 1") // the 1st or any Monday
	if !either.Match(time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)) || !either.Match(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatal("dom or dow")
	}
	if n := full.Next(mon); !n.Equal(sun.AddDate(0, 0, 7)) {
		t.Fatalf("next %v", n)
	}
	for _, bad := range []string{"", "* * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "*/0 * * * *", "5-1 * * * *", "a * * * *"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
