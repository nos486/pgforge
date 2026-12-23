package render

import (
	"encoding/json"
	"strings"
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
	// A messenger bot or a mail login needs its secret there, and only there.
	c.Monitoring.WebhookURL = ""
	c.Monitoring.Telegram.ChatID = -100
	c.Monitoring.EmailTo, c.Monitoring.SMTPSmarthost, c.Monitoring.SMTPFrom = []string{"a@example.com"}, "mail:587", "pg@example.com"
	c.Monitoring.SMTPUsername, c.Monitoring.SMTPTLS = "pg", "verify"
	if all, err = Cluster(c); err != nil {
		t.Fatal(err)
	}
	for node, files := range all {
		for _, p := range []string{WatchTelegramTokenPath, WatchSMTPPasswordPath} {
			f := find(files, p)
			if (f != nil) != (node == "lb-a" || node == "lb-b") {
				t.Errorf("%s: %s: %v", node, p, f)
			}
			if f != nil && (f.Mode != 0o600 || len(SecretNames(f.Content)) != 1) {
				t.Errorf("%s: %s: %+v", node, p, f)
			}
		}
	}
	if f := find(all["lb-a"], WatchJobPath); len(SecretNames(f.Content)) != 0 || !strings.Contains(string(f.Content), `"telegram_chat": -100`) {
		t.Errorf("%s", f.Content)
	}
	c.Monitoring.Telegram.ChatID, c.Monitoring.SMTPUsername = 0, ""
	// Without receivers there is nobody to tell.
	c.Monitoring.WebhookURL, c.Monitoring.EmailTo = "", nil
	if all, err = Cluster(c); err != nil {
		t.Fatal(err)
	}
	if f := find(all["lb-a"], WatchJobPath); string(f.Content) != "{}\n" {
		t.Errorf("no receivers: %s", f.Content)
	}
}
