package spec

import (
	"fmt"
	"net"
	"net/mail"
	"net/url"
	"strings"
)

// AlertOverride changes one alert rule for a cluster. Empty fields keep the
// rule as it is.
type AlertOverride struct {
	// Threshold replaces the number the rule compares with.
	Threshold *float64 `yaml:"threshold,omitempty" json:"threshold,omitempty"`
	// For is how long the condition must last, such as 10m.
	For string `yaml:"for,omitempty" json:"for,omitempty"`
	// Severity is critical, warning or info.
	Severity string `yaml:"severity,omitempty" json:"severity,omitempty"`
	// Disabled removes the rule.
	Disabled bool `yaml:"disabled,omitempty" json:"disabled,omitempty"`
}

// CheckAlerts validates monitoring.alerts against the rules. Package render,
// which has the rules, sets it.
var CheckAlerts func(c *Cluster) []Finding

// Secrets of the alert receivers, set by an operator with the alert settings.
const (
	SecretSMTPPassword  = "alert_smtp_password"
	SecretTelegramToken = "alert_telegram_token"
)

// Telegram is a chat of a Telegram bot, or of a messenger that offers the
// same bot API at its own address.
type Telegram struct {
	ChatID int64 `yaml:"chat_id,omitempty" json:"chat_id,omitempty"`
	// APIURL is the address of the bot API; empty means Telegram itself.
	APIURL string `yaml:"api_url,omitempty" json:"api_url,omitempty"`
}

// ReceiverSecrets are the secrets the configured receivers need.
func (m Monitoring) ReceiverSecrets() []string {
	var out []string
	if m.SendsEmail() && m.SMTPUsername != "" {
		out = append(out, SecretSMTPPassword)
	}
	if m.Telegram.ChatID != 0 {
		out = append(out, SecretTelegramToken)
	}
	return out
}

// HasReceiver reports whether alerts are sent anywhere.
func (m Monitoring) HasReceiver() bool {
	return m.WebhookURL != "" || m.SendsEmail() || m.Telegram.ChatID != 0
}

// validateReceivers checks everything that ends up in alertmanager.yml.
// Alertmanager refuses the whole file, for every cluster, over one bad value.
func (c *Cluster) validateReceivers() []Finding {
	m := c.Monitoring
	var fs []Finding
	bad := func(format string, a ...any) {
		fs = append(fs, Finding{Blocker, "monitoring", fmt.Sprintf(format, a...)})
	}
	for name, v := range map[string]string{"webhook_url": m.WebhookURL, "telegram.api_url": m.Telegram.APIURL} {
		if v == "" {
			continue
		}
		if u, err := url.Parse(v); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || unsafeYAML(v) {
			bad("%s must be an http or https address", name)
		}
	}
	if m.SMTPSmarthost != "" {
		if h, p, err := net.SplitHostPort(m.SMTPSmarthost); err != nil || h == "" || p == "" || unsafeYAML(m.SMTPSmarthost) {
			bad("smtp_smarthost must be host:port, such as mail.internal:587")
		}
	}
	for _, a := range append([]string{m.SMTPFrom}, m.EmailTo...) {
		if a == "" {
			continue
		}
		if _, err := mail.ParseAddress(a); err != nil || unsafeYAML(a) {
			bad("%q is not an e-mail address", a)
		}
	}
	if unsafeYAML(m.SMTPUsername) {
		bad("smtp_username has characters that are not allowed")
	}
	switch m.SMTPTLS {
	case "", "none":
		if m.SMTPUsername != "" {
			bad("smtp_username needs smtp_tls verify or skip-verify: the password is not sent in clear text")
		}
	case "verify", "skip-verify":
	default:
		bad("smtp_tls must be none, verify or skip-verify")
	}
	if m.Telegram.APIURL != "" && m.Telegram.ChatID == 0 {
		fs = append(fs, Finding{Warning, "monitoring", "telegram.api_url has no effect without telegram.chat_id"})
	}
	return fs
}

// unsafeYAML reports characters that would leave a double-quoted YAML string.
func unsafeYAML(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool { return r < ' ' || r == '"' || r == '\\' || r == 0x7f })
}
