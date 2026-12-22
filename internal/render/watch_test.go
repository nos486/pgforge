package render

import (
	"encoding/json"
	"testing"
)

func TestWatchJob(t *testing.T) {
	c := example(t)
	c.Monitoring.WebhookURL = "https://hooks.example.com/x"
	all, err := Cluster(c)
	if err != nil {
		t.Fatal(err)
	}
	for node, files := range all {
		f := find(files, WatchJobPath)
		if f == nil || f.Mode != 0o600 {
			t.Fatalf("%s: %v", node, f)
		}
		var j WatchJob
		if err := json.Unmarshal(f.Content, &j); err != nil {
			t.Fatal(err)
		}
		want := ""
		if node == "lb-a" || node == "lb-b" {
			want = "10.10.0.5:5000"
		}
		if j.Controller != want {
			t.Errorf("%s watches %q, want %q", node, j.Controller, want)
		}
	}
	// Without receivers there is nobody to tell.
	c.Monitoring.WebhookURL, c.Monitoring.EmailTo = "", nil
	if all, err = Cluster(c); err != nil {
		t.Fatal(err)
	}
	if f := find(all["lb-a"], WatchJobPath); string(f.Content) != "{}\n" {
		t.Errorf("no receivers: %s", f.Content)
	}
}
