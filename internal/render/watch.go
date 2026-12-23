package render

import (
	"encoding/json"
	"net"
	"slices"
	"strconv"

	"github.com/nos486/pgforge/internal/spec"
)

// WatchJobPath is where an agent reads that it watches the controller.
const WatchJobPath = "/app/pgforge-agent/config/watch.json"

// Credentials of the receivers, next to the job on the servers that watch.
const (
	WatchSMTPPasswordPath  = "/app/pgforge-agent/config/watch.smtp-password"
	WatchTelegramTokenPath = "/app/pgforge-agent/config/watch.telegram-token"
)

// watchers is how many servers of a cluster watch the controller: a second
// one, because the first may be lost together with the controller.
const watchers = 2

// WatchJob tells an agent to watch the controller. Every alert is sent from
// the controller, so nobody else would report that it is gone.
type WatchJob struct {
	Cluster    string `json:"cluster"`
	Node       string `json:"node"`
	Controller string `json:"controller"` // host:port of the registry gateway, which every node may reach
	Runbooks   string `json:"runbooks"`

	WebhookURL    string   `json:"webhook_url,omitempty"`
	SMTPSmarthost string   `json:"smtp_smarthost,omitempty"`
	SMTPFrom      string   `json:"smtp_from,omitempty"`
	EmailTo       []string `json:"email_to,omitempty"`
	SMTPUsername  string   `json:"smtp_username,omitempty"` // password in WatchSMTPPasswordPath
	SMTPTLS       string   `json:"smtp_tls,omitempty"`      // none, verify or skip-verify

	TelegramChat int64  `json:"telegram_chat,omitempty"` // token in WatchTelegramTokenPath
	TelegramAPI  string `json:"telegram_api,omitempty"`
}

// Watchers are the servers that watch the controller. Load balancers and the
// repository host come first: they have the least to do.
func Watchers(c *spec.Cluster) []spec.Server {
	var out []spec.Server
	for _, r := range []spec.Role{spec.RoleLB, spec.RoleRepo, spec.RoleMinIO, spec.RoleEtcd, spec.RoleDB} {
		for _, s := range c.With(r) {
			same := func(o spec.Server) bool { return o.IP == s.IP }
			if len(out) < watchers && !s.Has(spec.RoleController) && !slices.ContainsFunc(out, same) {
				out = append(out, s)
			}
		}
	}
	return out
}

// watchFiles returns the job of one server and the credentials it needs. A
// server that does not watch gets an empty job, which also ends an earlier
// watch.
func watchFiles(d data) ([]File, error) {
	b, watches, err := watchJob(d)
	if err != nil {
		return nil, err
	}
	// The webhook address may hold a token.
	files := []File{{Path: WatchJobPath, Mode: 0o600, Content: b}}
	if watches {
		for _, n := range d.C.Monitoring.ReceiverSecrets() {
			p := map[string]string{spec.SecretSMTPPassword: WatchSMTPPasswordPath, spec.SecretTelegramToken: WatchTelegramTokenPath}[n]
			files = append(files, File{Path: p, Mode: 0o600, Content: []byte(Secret(n))})
		}
	}
	return files, nil
}

func watchJob(d data) (job []byte, watches bool, err error) {
	m := d.C.Monitoring
	if d.Ctrl.IP == "" || !m.HasReceiver() ||
		!slices.ContainsFunc(Watchers(d.C), func(s spec.Server) bool { return s.Name == d.S.Name }) {
		return []byte("{}\n"), false, nil
	}
	j := WatchJob{Cluster: d.C.Name, Node: d.S.Name, WebhookURL: m.WebhookURL,
		Controller: net.JoinHostPort(d.Ctrl.IP, strconv.Itoa(d.P.Registry)), Runbooks: "https://" + d.Ctrl.IP + "/runbooks"}
	if m.SendsEmail() {
		j.SMTPSmarthost, j.SMTPFrom, j.EmailTo = m.SMTPSmarthost, m.SMTPFrom, m.EmailTo
		j.SMTPUsername, j.SMTPTLS = m.SMTPUsername, m.SMTPTLS
	}
	j.TelegramChat, j.TelegramAPI = m.Telegram.ChatID, m.Telegram.APIURL
	b, err := json.MarshalIndent(j, "", "  ")
	return append(b, '\n'), true, err
}
