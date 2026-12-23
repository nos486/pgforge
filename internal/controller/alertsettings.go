package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
	"github.com/nos486/pgforge/internal/store"
)

// alertSettings is the part of monitoring that decides which alerts exist
// and where they are sent.
type alertSettings struct {
	WebhookURL    string                        `json:"webhook_url"`
	SMTPSmarthost string                        `json:"smtp_smarthost"`
	SMTPFrom      string                        `json:"smtp_from"`
	SMTPUsername  string                        `json:"smtp_username"`
	SMTPTLS       string                        `json:"smtp_tls"`
	EmailTo       []string                      `json:"email_to"`
	Telegram      spec.Telegram                 `json:"telegram"`
	Alerts        map[string]spec.AlertOverride `json:"alerts"`
}

func settingsOf(m spec.Monitoring) alertSettings {
	return alertSettings{WebhookURL: m.WebhookURL, SMTPSmarthost: m.SMTPSmarthost, SMTPFrom: m.SMTPFrom, SMTPUsername: m.SMTPUsername,
		SMTPTLS: m.SMTPTLS, EmailTo: m.EmailTo, Telegram: m.Telegram, Alerts: m.Alerts}
}

func (s *Server) getAlertSettings(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c, err := s.loadSpec(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	secrets, err := s.Store.Secrets(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	watchers := []string{}
	for _, sv := range render.Watchers(c) {
		watchers = append(watchers, sv.Name)
	}
	writeJSON(w, http.StatusOK, map[string]any{"watchers": watchers, "settings": settingsOf(c.Monitoring), "receiver": c.Monitoring.HasReceiver(),
		"smtp_password_set": secrets[spec.SecretSMTPPassword] != "", "telegram_token_set": secrets[spec.SecretTelegramToken] != ""})
}

func (s *Server) putAlertSettings(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	var in struct {
		alertSettings
		SMTPPassword  string `json:"smtp_password"`
		TelegramToken string `json:"telegram_token"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<18))
	d.DisallowUnknownFields()
	if err := d.Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	for what, v := range map[string]string{"smtp_password": in.SMTPPassword, "telegram_token": in.TelegramToken} {
		if v != "" && !validS3Credential(v, 1, 256) {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("%s has at most 256 printable characters without spaces", what))
			return
		}
	}
	if s.jobs.busy(name) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": errBusy{}.Error()})
		return
	}
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	m := &c.Monitoring
	m.WebhookURL, m.SMTPSmarthost, m.SMTPFrom, m.SMTPUsername, m.SMTPTLS = in.WebhookURL, in.SMTPSmarthost, in.SMTPFrom, in.SMTPUsername, in.SMTPTLS
	m.EmailTo, m.Telegram, m.Alerts = in.EmailTo, in.Telegram, in.Alerts
	if rep := s.report(r.Context(), c); rep.Blocked {
		writeJSON(w, http.StatusUnprocessableEntity, rep)
		return
	}
	// The new passwords count before anything is stored, so that a missing
	// one is a clear answer here and not a failed job.
	given := map[string]string{spec.SecretSMTPPassword: in.SMTPPassword, spec.SecretTelegramToken: in.TelegramToken}
	secrets, err := s.Store.Secrets(r.Context(), name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for _, n := range m.ReceiverSecrets() {
		if given[n] == "" && secrets[n] == "" {
			writeErr(w, http.StatusBadRequest, map[string]error{spec.SecretSMTPPassword: errors.New("enter the password of the mail server"), spec.SecretTelegramToken: errors.New("enter the token of the bot")}[n])
			return
		}
	}
	text, err := yaml.Marshal(c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	version, err := s.Store.PutCluster(r.Context(), name, string(text), row.Version, actor(r), reason)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	for n, v := range given {
		if v == "" {
			continue
		}
		if err := s.Store.PutSecret(r.Context(), name, n, v); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	conn, secrets, err := s.connect(r.Context(), c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("version %d is stored but not loaded: %w", version, err))
		return
	}
	who, started := actor(r), time.Now().UTC()
	s.startJob(w, r, "alert-settings", name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		emit(orchestrator.Event{Stage: "alerting", Status: orchestrator.Started, Detail: "write the alert rules and receivers"})
		if err := orchestrator.ApplyAlerting(ctx, c, conn.Nodes, secrets); err != nil {
			emit(orchestrator.Event{Stage: "alerting", Status: orchestrator.Failed, Detail: err.Error()})
			return "", fmt.Errorf("%w (the settings are stored; the next Apply loads them)", err)
		}
		emit(orchestrator.Event{Stage: "alerting", Status: orchestrator.OK, Detail: "alert rules and receivers loaded"})
		// Nothing else differs from the version before, so if that one was
		// rolled out, this one is too.
		if applied, _, err := s.Store.LatestApplies(ctx); err == nil && applied[name].Version == row.Version && row.Version > 0 {
			return "", s.Store.AddApply(ctx, store.Apply{Job: "alerts-" + newID(), Cluster: name, Version: version, Kind: "alert-settings", Actor: who, Reason: reason,
				Started: started, Finished: time.Now().UTC(), OK: true})
		}
		return "", nil
	})
}
