package pgconfig

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/dialer"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/spec"
)

// slowPatroni answers per server; a server without an entry never answers.
type slowPatroni struct {
	PatroniAPI
	answers map[string]error
}

func (p slowPatroni) Cluster(ctx context.Context, base string) (*patroni.Cluster, error) {
	for ip, err := range p.answers {
		if strings.Contains(base, ip) {
			return &patroni.Cluster{Scope: ip}, err
		}
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// After a failover the first server of the list may be the one that is off.
func TestStateDoesNotWaitForASwitchedOffServer(t *testing.T) {
	c := &spec.Cluster{Servers: []spec.Server{
		{Name: "db1", IP: "10.0.0.1", Roles: []spec.Role{spec.RoleDB}},
		{Name: "db2", IP: "10.0.0.2", Roles: []spec.Role{spec.RoleDB}},
		{Name: "db3", IP: "10.0.0.3", Roles: []spec.Role{spec.RoleDB}},
	}}
	refused := errors.New("connection refused")
	for name, tc := range map[string]struct {
		answers map[string]error
		scope   string
		max     time.Duration
	}{
		"all answer":      {map[string]error{"10.0.0.1": nil, "10.0.0.2": nil}, "10.0.0.1", 200 * time.Millisecond},
		"first is silent": {map[string]error{"10.0.0.2": nil}, "10.0.0.2", dialer.Stagger + 500*time.Millisecond},
		"first refuses":   {map[string]error{"10.0.0.1": refused, "10.0.0.2": nil}, "10.0.0.2", 200 * time.Millisecond},
		"none runs":       {map[string]error{"10.0.0.1": refused, "10.0.0.2": refused, "10.0.0.3": refused}, "", 200 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			e := &Executor{Cluster: c, Patroni: slowPatroni{answers: tc.answers}}
			start := time.Now()
			cl, err := e.State(context.Background())
			if d := time.Since(start); d > tc.max {
				t.Errorf("answer after %v", d)
			}
			if tc.scope == "" {
				if err == nil || !strings.Contains(err.Error(), "refused") {
					t.Fatalf("%v, %v", cl, err)
				}
				return
			}
			if err != nil || cl.Scope != tc.scope {
				t.Fatalf("%+v, %v", cl, err)
			}
		})
	}
}
