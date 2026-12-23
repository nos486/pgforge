package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

// While the backup server is down, a database server works on the second
// repository itself: PostgreSQL's container has pgBackRest and the
// repository's credentials, because it archives WAL there. It lists and checks
// what is stored, and the primary takes backups. The backup server has no
// part in it.

// pgContainer is PostgreSQL's container on a database server.
const pgContainer = "postgres"

const directStatePath = "/app/pgforge-agent/data/backup-direct-state.json"

// DirectBackupRequest starts a backup into the second repository.
type DirectBackupRequest struct {
	Kind string `json:"kind"`
}

var stanzaSectionRE = regexp.MustCompile(`(?m)^\[([A-Za-z0-9_-]{1,64})\]\s*$`)

// direct is the backup of this database server's own pgBackRest.
func (b *Backup) newDirect() *Backup {
	return &Backup{X: b.X, Root: b.Root, Log: b.Log, onDB: true}
}

// directJob reads the stanza from the configuration of PostgreSQL's pgBackRest:
// a database server has no schedule file.
func (b *Backup) directJob() (*render.BackupJobSpec, error) {
	if _, err := readRepo2(b.Root, b.dir()); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(b.path(b.dir() + "/" + pgbackrestConfPath))
	if err != nil {
		return nil, err
	}
	for _, m := range stanzaSectionRE.FindAllStringSubmatch(string(raw), -1) {
		if m[1] != "global" {
			return &render.BackupJobSpec{Stanza: m[1], Repo2: "s3"}, nil
		}
	}
	return nil, errors.New("pgbackrest.conf names no stanza")
}

// pgbackrest is the start of a docker command that runs pgBackRest.
func (b *Backup) pgbackrest(args ...string) []string {
	if b.onDB {
		return append([]string{"exec", "-u", "postgres", pgContainer, "pgbackrest"}, args...)
	}
	return append([]string{"exec", b.project(), "pgbackrest"}, args...)
}

// directArgs are the backup options that differ on a database server. Nothing
// expires: the backup server does that when it is back, and it knows
// what an in-place restore still needs. delta=y in this configuration is meant for
// restores; a backup would read every file. The WAL takes longer to arrive, as
// every push tries the lost repository first.
var directArgs = []string{"--no-expire-auto", "--no-delta", "--archive-timeout=1800"}

func (s *Server) directRoutes(mux *http.ServeMux) {
	if s.Backup == nil {
		return
	}
	b := s.Backup.newDirect()
	p := &PITR{B: b}
	mux.HandleFunc("GET /v1/backup/direct", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, b.Status(time.Now()))
	})
	mux.HandleFunc("GET /v1/backup/direct/info", func(w http.ResponseWriter, r *http.Request) {
		out, err := b.InfoRepo(r.Context(), 2)
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("GET /v1/backup/direct/writer", func(w http.ResponseWriter, r *http.Request) {
		out, err := b.repo2Writer(r.Context())
		s.reply(w, r, "", out, err)
	})
	// Whether this server reads the first repository, on the backup server.
	mux.HandleFunc("GET /v1/backup/direct/repo1", func(w http.ResponseWriter, r *http.Request) {
		s.reply(w, r, "", map[string]bool{"reachable": true}, b.repo1Answers(r.Context()))
	})
	mux.HandleFunc("POST /v1/backup/direct/check", func(w http.ResponseWriter, r *http.Request) {
		var t PITRTarget
		if err := decode(r, &t); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if t.Repo != 2 {
			writeErr(w, http.StatusBadRequest, errors.New("a database server can only check the second repository"))
			return
		}
		out, err := p.Check(r.Context(), t, time.Now())
		s.reply(w, r, "", out, err)
	})
	mux.HandleFunc("POST /v1/backup/direct/run", func(w http.ResponseWriter, r *http.Request) {
		var req DirectBackupRequest
		if err := decode(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		switch req.Kind {
		case KindFull, KindDiff, KindIncr:
		default:
			writeErr(w, http.StatusBadRequest, fmt.Errorf("kind must be full, diff or incr, not %q", req.Kind))
			return
		}
		run, err := b.Start(r.Context(), BackupRequest{Kind: req.Kind, Repo: 2}, "controller")
		if errors.Is(err, ErrBusy) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		s.reply(w, r, "backup from this server into repo2", run, err)
	})
}

// DirectStatus is the state of the backups this database server took itself.
func (c *Client) DirectStatus(ctx context.Context) (*BackupState, error) {
	var out BackupState
	return &out, c.do(ctx, http.MethodGet, "/v1/backup/direct", nil, &out)
}

func (b *Backup) repo1Answers(ctx context.Context) error {
	j, err := b.job()
	if err != nil {
		return err
	}
	out, err := b.X.Exec(ctx, "docker", b.pgbackrest("--repo=1", "repo-ls", "backup/"+j.Stanza)...)
	return withPgbackrestError(out, err)
}

// DirectWriter is the other server that writes a backup into the second
// repository now, nil for none.
func (c *Client) DirectWriter(ctx context.Context) (*Repo2Writer, error) {
	var out *Repo2Writer
	err := c.do(ctx, http.MethodGet, "/v1/backup/direct/writer", nil, &out)
	return out, err
}

// DirectRepo1 fails when this server does not reach the first repository.
func (c *Client) DirectRepo1(ctx context.Context) error {
	var out map[string]bool
	return c.do(ctx, http.MethodGet, "/v1/backup/direct/repo1", nil, &out)
}

// DirectInfo lists the second repository from a database server.
func (c *Client) DirectInfo(ctx context.Context) (json.RawMessage, error) {
	var out json.RawMessage
	return out, c.do(ctx, http.MethodGet, "/v1/backup/direct/info", nil, &out)
}

// DirectCheck is PITRCheck on the second repository from a database server.
func (c *Client) DirectCheck(ctx context.Context, t PITRTarget) (*PITRCheck, error) {
	var out PITRCheck
	return &out, c.do(ctx, http.MethodPost, "/v1/backup/direct/check", t, &out)
}

// DirectRun starts a backup from the primary into the second repository.
func (c *Client) DirectRun(ctx context.Context, kind string) (*BackupRun, error) {
	var out BackupRun
	return &out, c.do(ctx, http.MethodPost, "/v1/backup/direct/run", DirectBackupRequest{Kind: kind}, &out)
}
