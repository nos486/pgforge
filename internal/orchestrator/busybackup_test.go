package orchestrator

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/nos486/pgforge/internal/agent"
)

// busyNode is a backup server whose full backup takes hours.
type busyNode struct {
	fakeNode
	before bool
}

func (busyNode) BackupRun(context.Context, agent.BackupRequest) (*agent.BackupRun, error) {
	return nil, fmt.Errorf("agent POST /v1/backup/run: 409 Conflict: %w: full", agent.ErrBusy)
}

func (n busyNode) BackupStatus(context.Context) (*agent.BackupState, error) {
	st := &agent.BackupState{Running: "full", Last: map[string]*agent.BackupRun{}}
	if n.before {
		st.Last[agent.KindStanzaCreate] = &agent.BackupRun{OK: true}
	}
	return st, nil
}

func TestApplyWhileABackupRuns(t *testing.T) {
	for _, before := range []bool{true, false} {
		w := newWorld(t)
		var detail string
		r := &Rollout{Cluster: w.c, Nodes: map[string]Node{}, OnEvent: func(e Event) { detail += e.Detail }}
		for _, s := range w.c.Servers {
			r.Nodes[s.Name] = busyNode{fakeNode{w: w, name: s.Name}, before}
		}
		err := r.backupStanza(context.Background(), map[string]map[string]bool{"pg-node1": {"/app/pgbackrest/config/pgbackrest.conf": before}})
		if (err == nil) != before {
			t.Fatalf("stanza was there %v: %v", before, err)
		}
		if before && !strings.Contains(detail, "a backup runs (full)") {
			t.Fatal(detail)
		}
		if before && r.left["repo"].Wait != WaitBackup {
			t.Fatalf("the changed settings are never checked: %v", r.left)
		}
	}
}
