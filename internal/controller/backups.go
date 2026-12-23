package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/orchestrator"
	"github.com/nos486/pgforge/internal/spec"
)

// backupNode returns the repository host's agent.
func (s *Server) backupNode(r *http.Request) (*spec.Cluster, *spec.Server, orchestrator.Node, int, error) {
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		return nil, nil, nil, 0, err
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		return nil, nil, nil, 0, err
	}
	repos := c.With(spec.RoleRepo)
	if len(repos) == 0 {
		return nil, nil, nil, 0, errors.New("this cluster has no backup repository")
	}
	if s.Connect == nil {
		return nil, nil, nil, 0, errors.New("agent connections are not configured")
	}
	conn, err := s.Connect(c)
	if err != nil {
		return nil, nil, nil, 0, err
	}
	return c, &repos[0], conn.Nodes[repos[0].Name], row.Version, nil
}

// backupStatus combines the agent's schedule state with `pgbackrest info`.
func (s *Server) backupStatus(w http.ResponseWriter, r *http.Request) {
	c, repo, node, _, err := s.backupNode(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*repoAnswer)
	defer cancel()
	st, err := node.BackupStatus(ctx)
	if err != nil && c.Backup.Repo2.Enabled() {
		s.backupStatusDirect(w, r, c, repo.Name, err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	out := map[string]any{"repository": repo.Name, "status": st}
	if r2 := s.repo2Summary(r.Context(), c); r2 != nil {
		out["repo2"] = r2
	}
	if info, err := node.BackupInfo(r.Context()); err == nil {
		out["info"] = json.RawMessage(info)
	} else {
		out["info_error"] = err.Error()
	}
	writeJSON(w, http.StatusOK, out)
}

// backupStatusDirect is backupStatus while the backup server is down: what the
// second repository holds, and the backups the primary took itself.
func (s *Server) backupStatusDirect(w http.ResponseWriter, r *http.Request, c *spec.Cluster, repo string, down error) {
	conn, err := s.Connect(c)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	out := map[string]any{"repository": repo, "repository_down": down.Error(), "status": &agent.BackupState{Last: map[string]*agent.BackupRun{}}}
	if r2 := s.repo2Summary(r.Context(), c); r2 != nil {
		out["repo2"] = r2
	}
	if name, n, err := s.directPrimary(r.Context(), c, conn, repo); err == nil {
		if st, err := n.BackupStatus(r.Context()); err == nil {
			out["status"], out["from"] = st, name
		}
	}
	info, _, err := directCheck(r.Context(), c, conn, func(ctx context.Context, ag directAgent) (json.RawMessage, error) { return ag.DirectInfo(ctx) })
	if err == nil {
		out["info"] = info
	} else {
		out["info_error"] = err.Error()
	}
	writeJSON(w, http.StatusOK, out)
}

// backupRun starts a backup, check or restore test and follows it as a job.
func (s *Server) backupRun(w http.ResponseWriter, r *http.Request) {
	kind := r.URL.Query().Get("kind")
	switch kind {
	case agent.KindFull, agent.KindDiff, agent.KindIncr, agent.KindCheck, agent.KindRestoreTest, agent.KindStanzaCreate, agent.KindRepo2Init:
	default:
		writeErr(w, http.StatusBadRequest, fmt.Errorf("kind must be full, diff, incr, check, stanza-create, restore-test or repo2-init"))
		return
	}
	repo := 0
	switch q := r.URL.Query().Get("repo"); q {
	case "", "all":
	case "1", "2":
		repo = int(q[0] - '0')
	default:
		writeErr(w, http.StatusBadRequest, fmt.Errorf("repo must be 1, 2 or all"))
		return
	}
	mode := r.URL.Query().Get("mode")
	if mode != "" && (kind != agent.KindRestoreTest || !spec.ValidRestoreTestMode(mode)) {
		writeErr(w, http.StatusBadRequest, errors.New("mode is for a restore test: auto, full or sample"))
		return
	}
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	c, host, node, version, err := s.backupNode(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if repo == 2 && !c.Backup.Repo2.Enabled() {
		writeErr(w, http.StatusBadRequest, agent.ErrNoRepo2)
		return
	}
	if repo != 0 && kind != agent.KindFull && kind != agent.KindDiff && kind != agent.KindIncr {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("only full, diff and incr backups run on one repository"))
		return
	}
	if c.IsStandbyCluster() && kind != agent.KindRestoreTest && kind != agent.KindRepo2Init {
		writeErr(w, http.StatusConflict, fmt.Errorf("%s is a DR standby site: it takes no backups of its own until it is promoted; run this on its primary site", c.Name))
		return
	}
	poll := s.BackupPoll
	if poll <= 0 {
		poll = 5 * time.Second
	}
	if repo != 0 {
		reason += repoLabel(repo)
	}
	// Backups and restore tests of several TB run for hours: they do not keep
	// a switchover or each other waiting. The agent runs one of each at a time.
	slot := c.Name
	switch kind {
	case agent.KindFull, agent.KindDiff, agent.KindIncr:
		if id, busy := s.jobIn(c.Name); busy { // for example an upgrade or an in-place restore
			writeJSON(w, http.StatusConflict, map[string]string{"error": errBusy{id}.Error(), "job": id})
			return
		}
		slot += "/backup"
	case agent.KindRestoreTest:
		slot += "/restore-test"
	}
	runner, name := backupRunner(node), host.Name
	if slot == c.Name+"/backup" && repo != 1 && c.Backup.Repo2.Enabled() && !repoAnswers(r.Context(), node) {
		conn, err := s.Connect(c)
		if err == nil {
			name, runner, err = s.directPrimary(r.Context(), c, conn, host.Name)
		}
		if err != nil {
			writeErr(w, http.StatusBadGateway, fmt.Errorf("the backup server %s does not answer, and the primary cannot back up to repo2 itself: %w", host.Name, err))
			return
		}
		repo = 2
		reason += " (from " + name + " to repo2: the backup server " + host.Name + " does not answer)"
	}
	s.startJobIn(w, r, slot, "backup", c.Name, version, reason, func(ctx context.Context, emit func(orchestrator.Event)) (string, error) {
		return "", runBackupAndWait(ctx, runner, name, agent.BackupRequest{Kind: kind, Repo: repo, Mode: mode}, poll, emit)
	})
}

type repo2Credentials struct {
	Key    string `json:"key"`
	Secret string `json:"secret"`
}

// putRepo2Credentials stores the access key of an external S3 store
// (backup.repo2.type s3). PGForge never generates them; the next Apply
// writes them into pgbackrest.conf. MinIO's keys are generated instead.
func (s *Server) putRepo2Credentials(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	row, err := s.Store.GetCluster(r.Context(), r.PathValue("name"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	c, _, err := parseSpec(strings.NewReader(row.Spec))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if c.Backup.Repo2.Type != spec.Repo2S3 {
		writeErr(w, http.StatusBadRequest, errors.New("credentials are set only for backup.repo2.type s3; MinIO's keys are generated"))
		return
	}
	var body repo2Credentials
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<14)).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !validS3Credential(body.Key, 3, 128) || !validS3Credential(body.Secret, 8, 256) {
		writeErr(w, http.StatusBadRequest, errors.New("key (3-128) and secret (8-256) are printable characters without spaces"))
		return
	}
	for name, v := range map[string]string{spec.SecretRepo2Key: body.Key, spec.SecretRepo2KeySecret: body.Secret} {
		if err := s.Store.PutSecret(r.Context(), c.Name, name, v); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	_ = s.Store.Audit(r.Context(), actor(r), "backup.repo2-credentials", c.Name, "S3 access key of repo2 set (key "+maskKey(body.Key)+"): "+reason)
	writeJSON(w, http.StatusOK, map[string]any{"set": true, "next": "apply the cluster to write them into pgbackrest.conf"})
}

func validS3Credential(v string, min, max int) bool {
	if len(v) < min || len(v) > max {
		return false
	}
	for _, r := range v {
		if r <= ' ' || r > '~' {
			return false
		}
	}
	return true
}

// maskKey shows the first four characters of an access key id for the audit trail.
func maskKey(k string) string {
	if len(k) <= 4 {
		return "****"
	}
	return k[:4] + "****"
}

// repo2Summary is what the panel shows about the second repository.
func (s *Server) repo2Summary(ctx context.Context, c *spec.Cluster) map[string]any {
	r := c.Backup.Repo2
	if !r.Enabled() {
		return nil
	}
	out := map[string]any{"type": r.Type, "endpoint": c.Repo2Endpoint(), "bucket": r.Bucket, "path": r.Path,
		"retention_full": r.RetentionFull, "retention_diff": r.RetentionDiff}
	if r.Type == spec.Repo2S3 {
		have, err := s.Store.Secrets(ctx, c.Name)
		out["credentials_set"] = err == nil && have[spec.SecretRepo2Key] != "" && have[spec.SecretRepo2KeySecret] != ""
	}
	return out
}
