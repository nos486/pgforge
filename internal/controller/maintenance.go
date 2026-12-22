package controller

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/nos486/pgforge/internal/window"
	"gopkg.in/yaml.v3"
)

// putMaintenance sets the maintenance windows of a cluster. The windows are
// used by the controller only (scheduled restarts, certificate renewal) and
// change nothing on the servers, so the new version counts as rolled out
// wherever the previous one was.
func (s *Server) putMaintenance(w http.ResponseWriter, r *http.Request) {
	reason, ok := needReason(w, r)
	if !ok {
		return
	}
	var in struct {
		Windows []string `json:"windows"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var ws []string
	for _, x := range in.Windows {
		if x = strings.TrimSpace(x); x != "" {
			ws = append(ws, x)
		}
	}
	if _, err := window.ParseAll(ws); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	name := r.PathValue("name")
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
	if slices.Equal(c.Maintenance.Windows, ws) {
		writeJSON(w, http.StatusOK, map[string]any{"version": row.Version, "windows": ws, "changed": false})
		return
	}
	c.Maintenance.Windows = ws
	if _, _, err := clusterWindows(c); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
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
	if err := s.Store.LinkApplied(r.Context(), name, row.Version, version); err != nil {
		writeErr(w, http.StatusInternalServerError, errors.Join(errors.New("the windows are stored, but the version is not linked to the rollout"), err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "windows": ws, "changed": true})
}
