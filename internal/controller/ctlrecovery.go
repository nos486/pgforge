package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/ctlbackup"
	"github.com/nos486/pgforge/internal/ctlha"
)

// The recovery key, the archives and the restore of the controller in the
// panel (docs/controller-recovery.md).

// createRecoveryKey hands out the private half once; the controller keeps
// only the public one. The key counts after a second call with its
// fingerprint in confirm: the person has stored the file by then.
func (s *Server) createRecoveryKey(w http.ResponseWriter, r *http.Request) {
	reason := strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))
	if reason == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	var in struct {
		Confirm string `json:"confirm"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<12)).Decode(&in); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if s.CtlBackup == nil {
		writeErr(w, http.StatusConflict, errors.New("controller backups are not configured"))
		return
	}
	fail := func(err error) {
		if errors.Is(err, ctlbackup.ErrHasKey) {
			err = fmt.Errorf("%w; docs/controller-recovery.md says how to replace a lost one", err)
		}
		writeErr(w, http.StatusConflict, err)
	}
	if in.Confirm != "" {
		if err := s.CtlBackup.ConfirmKey(in.Confirm); err != nil {
			fail(err)
			return
		}
		_ = s.Store.Audit(r.Context(), actor(r), "controller.recovery-key.confirm", in.Confirm, reason)
		s.backupSoon(actor(r), "first backup with recovery key "+in.Confirm)
		writeJSON(w, http.StatusOK, map[string]string{"fingerprint": in.Confirm})
		return
	}
	k, err := s.CtlBackup.CreateKey()
	if err != nil {
		fail(err)
		return
	}
	priv, err := k.MarshalPrivate()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "controller.recovery-key.create", k.Fingerprint(), reason)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]string{"key": string(priv), "fingerprint": k.Fingerprint(),
		"file": "pgforge-recovery-" + k.Fingerprint() + ".key"})
}

// backupSoon writes a controller backup in the background when there is a
// recovery key.
func (s *Server) backupSoon(who, reason string) {
	b := s.CtlBackup
	if b == nil || b.Key() == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
		defer cancel()
		_, _ = b.RunOnce(ctx, who, reason) // logged, audited and kept as the last run
	}()
}

// BackupNewSecrets writes a controller backup some time after a password or an
// encryption key was stored. Without it a controller restored from the last
// nightly backup cannot take over the version that uses the new one, and nobody
// can read a repository encrypted with it.
func (s *Server) BackupNewSecrets(after time.Duration) {
	var mu sync.Mutex
	waits := map[string]bool{}
	s.Store.OnSecret = func(cluster string) {
		mu.Lock()
		defer mu.Unlock()
		if len(waits) == 0 {
			time.AfterFunc(after, func() {
				mu.Lock()
				names := slices.Sorted(maps.Keys(waits))
				waits = map[string]bool{}
				mu.Unlock()
				s.backupSoon("system", "new passwords or keys of "+strings.Join(names, ", "))
			})
		}
		waits[cluster] = true
	}
}

func (s *Server) downloadControllerBackup(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("file")
	if s.CtlBackup == nil {
		writeErr(w, http.StatusNotFound, errors.New("controller backups are not configured"))
		return
	}
	// Only names of the list, so no path can lead elsewhere.
	files, err := ctlbackup.List(s.CtlBackup.Dir)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	for _, f := range files {
		if f.Name == name {
			_ = s.Store.Audit(r.Context(), actor(r), "controller.backup.download", name, "")
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
			w.Header().Set("Cache-Control", "no-store")
			http.ServeFile(w, r, filepath.Join(s.CtlBackup.Dir, name))
			return
		}
	}
	writeErr(w, http.StatusNotFound, fmt.Errorf("no controller backup %q", name))
}

// maxRestore bounds an uploaded archive; it holds a database and small files.
const maxRestore = 512 << 20

// restoreController makes this new, empty controller the one of a backup:
// it unpacks and checks the archive, then restarts on it.
func (s *Server) restoreController(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.Header.Get("X-PGForge-Reason")) == "" {
		writeErr(w, http.StatusBadRequest, errors.New("X-PGForge-Reason is required"))
		return
	}
	if s.CtlBackup == nil || s.CtlBackup.DataDir == "" || s.Restart == nil {
		writeErr(w, http.StatusConflict, errors.New("this controller cannot restore from the panel; use pgforge restore"))
		return
	}
	empty := func() bool {
		l, err := s.Store.ListClusters(r.Context())
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return false
		}
		if len(l) > 0 {
			writeErr(w, http.StatusConflict, errors.New("this controller manages clusters already; only a new one can be restored from the panel (use pgforge restore on the server)"))
			return false
		}
		return true
	}
	if !empty() {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRestore)
	if err := r.ParseMultipartForm(8 << 20); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	defer r.MultipartForm.RemoveAll()
	f, _, err := r.FormFile("archive")
	if err != nil {
		writeErr(w, http.StatusBadRequest, errors.New("choose the backup file (.pgfbak)"))
		return
	}
	defer f.Close()
	sealed, err := io.ReadAll(f)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	desc, err := ctlbackup.Describe(sealed)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	var key ctlbackup.Key
	if text := strings.TrimSpace(r.PostFormValue("key")); text != "" {
		if key.Recovery, err = ctlbackup.ParseRecoveryKey([]byte(text)); err != nil {
			writeErr(w, http.StatusUnprocessableEntity, err)
			return
		}
		if !key.Recovery.HasPrivate() {
			writeErr(w, http.StatusUnprocessableEntity, errors.New("this is the public half; the private recovery key is needed"))
			return
		}
	} else if p := r.PostFormValue("passphrase"); p != "" {
		key.Passphrase = []byte(p)
	} else {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("the backup is encrypted with %s; give that key", desc))
		return
	}
	if !empty() { // the upload took a while
		return
	}
	res, err := ctlbackup.Stage(context.WithoutCancel(r.Context()), sealed, key, s.CtlBackup.DataDir, actor(r), func(dir string) error { _, err := ctlha.RaiseEpoch(dir); return err })
	if errors.Is(err, ctlbackup.ErrWrongKey) {
		writeErr(w, http.StatusUnprocessableEntity, fmt.Errorf("%w; the backup is encrypted with %s", err, desc))
		return
	}
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	clusters := []string{}
	for _, c := range res.Manifest.Clusters {
		clusters = append(clusters, c.Name)
	}
	s.Log.Warn("a controller backup was restored; restarting on it", "created_at", res.Manifest.CreatedAt, "clusters", clusters, "by", actor(r))
	writeJSON(w, http.StatusOK, map[string]any{"clusters": clusters, "created_at": res.Manifest.CreatedAt,
		"host": res.Manifest.Host, "version": res.Manifest.Version, "restarting": true})
	time.AfterFunc(time.Second, s.Restart) // after the answer
}
