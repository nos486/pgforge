package controller

import (
	"errors"
	"net/http"

	"github.com/nos486/pgforge/internal/render"
	"github.com/nos486/pgforge/internal/spec"
)

// Effective value of a parameter (plan §8b.5): which value a session gets on
// each node for a database and role, and the layer it comes from. Order,
// strongest first: role in database > role > database > node override >
// cluster > PGForge default > PostgreSQL default. A SET in the session
// itself beats all of them.

// EffectiveLayer is one place the parameter is set.
type EffectiveLayer struct {
	Layer    string `json:"layer"` // postgres-default | pgforge-default | cluster | node | database | role | role-in-database
	Node     string `json:"node,omitempty"`
	Database string `json:"database,omitempty"`
	Role     string `json:"role,omitempty"`
	Value    string `json:"value"`
}

// EffectiveNode is the result on one DB server.
type EffectiveNode struct {
	Node   string         `json:"node"`
	Value  string         `json:"value"`
	Source EffectiveLayer `json:"source"`
}

// Effective resolves name for a session of role in database ("" = any).
func Effective(c *spec.Cluster, name, pgDefault, database, role string) ([]EffectiveLayer, []EffectiveNode, error) {
	cluster, err := render.ClusterParameters(c)
	if err != nil {
		return nil, nil, err
	}
	var layers []EffectiveLayer
	base := EffectiveLayer{Layer: "postgres-default", Value: pgDefault}
	if pgDefault != "" {
		layers = append(layers, base)
	}
	if v, ok := cluster[name]; ok {
		l := EffectiveLayer{Layer: "pgforge-default", Value: v}
		if _, explicit := c.Parameters[name]; explicit {
			l.Layer = "cluster"
		}
		layers = append(layers, l)
		base = l
	}
	nodeLayer := map[string]EffectiveLayer{}
	for _, s := range c.With(spec.RoleDB) {
		if v, ok := s.Overrides[name]; ok {
			l := EffectiveLayer{Layer: "node", Node: s.Name, Value: v}
			layers = append(layers, l)
			nodeLayer[s.Name] = l
		}
	}
	var dbL, roleL, bothL *EffectiveLayer
	for _, d := range c.DBRoleSettings {
		v, ok := d.Parameters[name]
		if !ok {
			continue
		}
		l := EffectiveLayer{Database: d.Database, Role: d.Role, Value: v}
		switch {
		case d.Database != "" && d.Role != "":
			l.Layer = "role-in-database"
			if d.Database == database && d.Role == role {
				bothL = &l
			}
		case d.Role != "":
			l.Layer = "role"
			if d.Role == role {
				roleL = &l
			}
		default:
			l.Layer = "database"
			if d.Database == database {
				dbL = &l
			}
		}
		layers = append(layers, l)
	}
	var nodes []EffectiveNode
	for _, s := range c.With(spec.RoleDB) {
		src := base
		if l, ok := nodeLayer[s.Name]; ok {
			src = l
		}
		for _, l := range []*EffectiveLayer{dbL, roleL, bothL} {
			if l != nil {
				src = *l
			}
		}
		nodes = append(nodes, EffectiveNode{Node: s.Name, Value: src.Value, Source: src})
	}
	return layers, nodes, nil
}

func (s *Server) getEffective(w http.ResponseWriter, r *http.Request) {
	c, version, err := s.currentSpec(r)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	q := r.URL.Query()
	name := q.Get("name")
	if name == "" {
		writeErr(w, http.StatusBadRequest, errors.New("name is required"))
		return
	}
	def, unit, apply := "", "", ""
	if cat := s.Catalogs[c.PGMajor]; cat != nil {
		if p, ok := cat.Params[name]; ok {
			def, unit, apply = p.BootVal, p.Unit, p.Apply
		}
	}
	layers, nodes, err := Effective(c, name, def, q.Get("database"), q.Get("role"))
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"version": version, "name": name, "unit": unit, "apply": apply,
		"layers": layers, "nodes": nodes, "note": "A SET in the session itself overrides every layer"})
}
