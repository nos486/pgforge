package agent

import "testing"

func TestWALCounter(t *testing.T) {
	var c walCounter
	for i, step := range []struct {
		app, want float64
	}{{1000, 0}, {1500, 500}, {1200, 500}, {1300, 600}} { // statements were forgotten in the third read
		got := c.update(map[string]float64{"app": step.app, "log": 7})
		if got["app"] != step.want || got["log"] != 0 {
			t.Fatalf("read %d: %v, want %v", i, got, step.want)
		}
	}
	if got := c.update(map[string]float64{"app": 1300}); len(got) != 1 {
		t.Errorf("a dropped database is still reported: %v", got)
	}
}
