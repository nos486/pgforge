package render

import (
	"os"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/spec"
)

func TestAlertOverrides(t *testing.T) {
	c := example(t)
	rules, err := AlertRules(c)
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) < 80 {
		t.Fatalf("only %d rules", len(rules))
	}
	with := 0
	for _, r := range rules {
		if r.Threshold != nil {
			with++
		}
	}
	t.Logf("%d of %d rules have a threshold", with, len(rules))
	if with < 40 {
		t.Errorf("only %d rules have a threshold", with)
	}

	v, day := 0.5, 86400.0
	c.Monitoring.Alerts = map[string]spec.AlertOverride{
		"NodeCpuHigh":     {Threshold: &v, For: "20m", Severity: "info"},
		"PgTempFilesHigh": {Disabled: true},
		"BackupAnyTooOld": {Threshold: &day},
	}
	if fs := checkAlerts(c); len(fs) != 0 {
		t.Errorf("findings: %v", fs)
	}
	var out string
	for _, f := range controllerFiles(t, c) {
		if strings.HasSuffix(f.Path, "/rules/"+c.Name+".yml") {
			out = string(f.Content)
		}
	}
	if strings.Contains(out, "PgTempFilesHigh") {
		t.Error("a disabled rule is still rendered")
	}
	if !strings.Contains(out, "> 86400) unless on ()") {
		t.Error("the limit of BackupAnyTooOld is not changed in place")
	}
	i := strings.Index(out, "alert: NodeCpuHigh")
	if i < 0 {
		t.Fatal("NodeCpuHigh is gone")
	}
	block := out[i:min(len(out), i+600)]
	for _, want := range []string{"> 0.5", "for: 20m", "severity: info"} {
		if !strings.Contains(block, want) {
			t.Errorf("%q is missing in:\n%s", want, block)
		}
	}

	c.Monitoring.Alerts = map[string]spec.AlertOverride{
		"Nope": {Disabled: true}, "PatroniNoLeader": {Threshold: &v}, "NodeCpuHigh": {For: "soon", Severity: "bad"},
	}
	blockers := 0
	for _, f := range checkAlerts(c) {
		if f.Severity == spec.Blocker {
			blockers++
		}
	}
	if blockers != 4 {
		t.Errorf("%d blockers, want 4: %v", blockers, checkAlerts(c))
	}
}

func controllerFiles(t *testing.T, c *spec.Cluster) []File {
	t.Helper()
	files, err := Server(c, c.With(spec.RoleController)[0])
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestAlertReceivers(t *testing.T) {
	c := example(t)
	c.Monitoring.EmailTo, c.Monitoring.SMTPSmarthost, c.Monitoring.SMTPFrom = []string{"ops@example.com"}, "mail.internal:587", "pgforge@example.com"
	c.Monitoring.SMTPUsername, c.Monitoring.SMTPTLS = "pgforge", "skip-verify"
	c.Monitoring.Telegram = spec.Telegram{ChatID: -1001234567890, APIURL: "https://bot.internal"}
	files := map[string]File{}
	for _, f := range controllerFiles(t, c) {
		files[f.Path] = f
	}
	am := string(files["/app/alertmanager/config/alertmanager.yml"].Content)
	for _, want := range []string{`auth_password_file: "/etc/alertmanager/` + c.Name + `.smtp-password"`, "require_tls: true", "insecure_skip_verify: true",
		"chat_id: -1001234567890", `api_url: "https://bot.internal"`, `bot_token_file: "/etc/alertmanager/` + c.Name + `.telegram-token"`} {
		if !strings.Contains(am, want) {
			t.Errorf("%q is missing in:\n%s", want, am)
		}
	}
	if strings.Contains(am, "secret:") {
		t.Error("the shared alertmanager.yml names a secret: another cluster could not render it")
	}
	for _, ext := range []string{"smtp-password", "telegram-token"} {
		f := files["/app/alertmanager/config/"+c.Name+"."+ext]
		if len(SecretNames(f.Content)) != 1 || f.Mode != 0o600 || f.UID != UIDAlertmanager {
			t.Errorf("%s: %+v", ext, f)
		}
	}
	if out := os.Getenv("PGFORGE_AM_OUT"); out != "" { // for amtool check-config
		if err := os.WriteFile(out, []byte(am), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range c.Validate() {
		if f.Severity == spec.Blocker {
			t.Error(f)
		}
	}
	c.Monitoring.WebhookURL = "http://x\"\n  - bad"
	c.Monitoring.SMTPTLS = "none"
	n := 0
	for _, f := range c.Validate() {
		if f.Severity == spec.Blocker && f.Rule == "monitoring" {
			n++
		}
	}
	if n != 2 {
		t.Errorf("%d blockers, want 2 (webhook address, password without TLS)", n)
	}
}
