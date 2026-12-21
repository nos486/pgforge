package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/store"
)

// Parameter templates and export/import (plan §8b.6): a named parameter set
// is stored on the controller, exported as signed YAML, imported on another
// controller, and planned onto a cluster like any change set.

const templateKind = "pgforge/parameter-template"

var templateName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

// TemplateDoc is the exported form of a template.
type TemplateDoc struct {
	Kind        string            `yaml:"kind" json:"kind"`
	Name        string            `yaml:"name" json:"name"`
	PGMajor     int               `yaml:"pg_major" json:"pg_major"`
	Description string            `yaml:"description,omitempty" json:"description,omitempty"`
	Parameters  map[string]string `yaml:"parameters" json:"parameters"`
	ExportedAt  string            `yaml:"exported_at,omitempty" json:"exported_at,omitempty"`
	Signature   *DocSignature     `yaml:"signature,omitempty" json:"signature,omitempty"`
}

// DocSignature is an Ed25519 signature over the document's payload.
type DocSignature struct {
	Key         string `yaml:"key" json:"key"`
	Fingerprint string `yaml:"fingerprint" json:"fingerprint"`
	Value       string `yaml:"value" json:"value"`
}

// payload is what the signature covers: kind, name, major, description and
// parameters (JSON with sorted keys), not the export time or the signature.
func (d TemplateDoc) payload() []byte {
	b, _ := json.Marshal(struct {
		Kind        string            `json:"kind"`
		Name        string            `json:"name"`
		PGMajor     int               `json:"pg_major"`
		Description string            `json:"description"`
		Parameters  map[string]string `json:"parameters"`
	}{d.Kind, d.Name, d.PGMajor, d.Description, d.Parameters})
	return b
}

// templateProblems checks a template's parameters: no managed parameters,
// a known PostgreSQL major, and the catalog's type and range rules.
func (s *Server) templateProblems(t store.Template) []string {
	var out []string
	if !templateName.MatchString(t.Name) {
		out = append(out, "name must be lower case letters, digits, '.', '_' or '-' (at most 63)")
	}
	if _, ok := s.Compat.Find(t.PGMajor); !ok {
		out = append(out, fmt.Sprintf("PostgreSQL %d is not in compat.yaml", t.PGMajor))
	}
	if len(t.Parameters) == 0 {
		out = append(out, "a template needs at least one parameter")
	}
	keys := make([]string, 0, len(t.Parameters))
	for k := range t.Parameters {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	cat := s.Catalogs[t.PGMajor]
	for _, k := range keys {
		if render.Managed[k] {
			out = append(out, k+": managed by PGForge, not allowed in a template")
			continue
		}
		if cat != nil {
			if err := cat.Check(k, t.Parameters[k]); err != nil {
				out = append(out, k+": "+err.Error())
			}
		}
	}
	return out
}

func (s *Server) listTemplates(w http.ResponseWriter, r *http.Request) {
	l, err := s.Store.Templates(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) getTemplate(w http.ResponseWriter, r *http.Request) {
	t, err := s.Store.GetTemplate(r.Context(), r.PathValue("tname"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

// putTemplate stores a template from a body {pg_major, description,
// parameters} or {from_cluster, description} (the cluster's current
// parameters). If-Match: 0 creates; a reason is required.
func (s *Server) putTemplate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		PGMajor     int               `json:"pg_major"`
		Description string            `json:"description"`
		Parameters  map[string]string `json:"parameters"`
		FromCluster string            `json:"from_cluster"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	base, err := strconv.Atoi(strings.Trim(r.Header.Get("If-Match"), `"`))
	if err != nil {
		writeErr(w, http.StatusPreconditionRequired, errors.New("If-Match with the base version is required (0 for a new template)"))
		return
	}
	t := store.Template{Name: r.PathValue("tname"), PGMajor: req.PGMajor, Description: strings.TrimSpace(req.Description), Parameters: req.Parameters}
	if req.FromCluster != "" {
		row, err := s.Store.GetCluster(r.Context(), req.FromCluster)
		if err != nil {
			writeStoreErr(w, err)
			return
		}
		c, _, err := parseSpec(strings.NewReader(row.Spec))
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		t.PGMajor, t.Parameters = c.PGMajor, c.Parameters
		if t.Description == "" {
			t.Description = fmt.Sprintf("parameters of cluster %s, version %d", c.Name, row.Version)
		}
	}
	s.storeTemplate(w, r, t, base, nil)
}

func (s *Server) storeTemplate(w http.ResponseWriter, r *http.Request, t store.Template, base int, extra map[string]any) {
	if p := s.templateProblems(t); len(p) > 0 {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "the template is not valid", "problems": p})
		return
	}
	v, err := s.Store.PutTemplate(r.Context(), t, base, actor(r), strings.TrimSpace(r.Header.Get("X-PGForge-Reason")))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	out := map[string]any{"name": t.Name, "version": v}
	for k, x := range extra {
		out[k] = x
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) deleteTemplate(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.DeleteTemplate(r.Context(), r.PathValue("tname"), actor(r), strings.TrimSpace(r.Header.Get("X-PGForge-Reason"))); err != nil {
		writeStoreErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// exportTemplate returns the template as YAML signed by this controller.
func (s *Server) exportTemplate(w http.ResponseWriter, r *http.Request) {
	t, err := s.Store.GetTemplate(r.Context(), r.PathValue("tname"))
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	d := TemplateDoc{Kind: templateKind, Name: t.Name, PGMajor: t.PGMajor, Description: t.Description, Parameters: t.Parameters,
		ExportedAt: time.Now().UTC().Format(time.RFC3339)}
	pub, sig := s.Store.Sign(d.payload())
	d.Signature = &DocSignature{Key: pub, Fingerprint: store.KeyFingerprint(pub), Value: sig}
	b, err := yaml.Marshal(d)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = s.Store.Audit(r.Context(), actor(r), "template.export", t.Name, fmt.Sprintf("version=%d", t.Version))
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="`+t.Name+`.template.yaml"`)
	_, _ = w.Write(b)
}

// importTemplate reads an exported template. A signature that does not
// match the content is refused; a document that is unsigned or signed by
// another controller needs ?allow_foreign=1. ?name= renames it; If-Match
// (default 0) replaces an existing template.
func (s *Server) importTemplate(w http.ResponseWriter, r *http.Request) {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var d TemplateDoc
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&d); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("template: %w", err))
		return
	}
	if d.Kind != templateKind {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("kind must be %s", templateKind))
		return
	}
	signer := "unsigned"
	switch {
	case d.Signature == nil:
	case !store.Verify(d.Signature.Key, d.Signature.Value, d.payload()):
		writeErr(w, http.StatusUnprocessableEntity, errors.New("the signature does not match the content: the file was changed after export"))
		return
	case d.Signature.Key == s.Store.PublicKey():
		signer = "this controller"
	default:
		signer = "another controller (" + store.KeyFingerprint(d.Signature.Key) + ")"
	}
	if signer != "this controller" && r.URL.Query().Get("allow_foreign") != "1" {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "the template is " + signer + "; check it and import again with allow_foreign=1", "signer": signer})
		return
	}
	name := d.Name
	if n := r.URL.Query().Get("name"); n != "" {
		name = n
	}
	base := 0
	if h := r.Header.Get("If-Match"); h != "" {
		if base, err = strconv.Atoi(strings.Trim(h, `"`)); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	t := store.Template{Name: name, PGMajor: d.PGMajor, Description: d.Description, Parameters: d.Parameters}
	s.storeTemplate(w, r, t, base, map[string]any{"signer": signer})
}

// exportCluster returns the stored desired state as cluster.yaml (no
// secrets: they live encrypted in the controller and are not exported).
func (s *Server) exportCluster(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	row, err := s.Store.GetCluster(r.Context(), name)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	text := row.Spec
	if v := r.URL.Query().Get("version"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		ver, err := s.Store.GetVersion(r.Context(), name, n)
		if err != nil {
			writeStoreErr(w, err)
			return
		}
		row.Version, text = n, ver.Spec
	}
	_ = s.Store.Audit(r.Context(), actor(r), "cluster.export", name, fmt.Sprintf("version=%d", row.Version))
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s-v%d.yaml"`, name, row.Version))
	fmt.Fprintf(w, "# PGForge desired state of cluster %s, version %d, exported %s.\n# Import: PUT /api/v1/clusters/%s with If-Match and X-PGForge-Reason.\n",
		name, row.Version, time.Now().UTC().Format(time.RFC3339), name)
	_, _ = io.WriteString(w, text)
}
