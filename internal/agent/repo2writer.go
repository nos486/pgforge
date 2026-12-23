package agent

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/render"
)

// Two servers can take backups into repo2: the backup server, and the primary
// while the backup server is away (direct.go). The locks of pgBackRest are
// files on one server. A second server takes the unfinished backup of the first for
// one to resume, writes into the same directory, and both report success. So
// who writes says so in an object next to the repository, and renews it.

// ErrRepo2InUse means another server writes a backup into repo2.
var ErrRepo2InUse = errors.New("another server is writing a backup into repo2")

// Variables for tests.
var (
	repo2WriterRenew  = 4 * time.Minute
	repo2WriterStale  = 15 * time.Minute
	repo2WriterSettle = 20 * time.Second
	// repo2Quiet: an unfinished backup of a server that does not renew any more
	// is taken over when no file arrived in it for this long. A file of 1 GB takes
	// a while over a poor link.
	repo2Quiet = time.Hour
)

// Repo2Writer is the object in the bucket.
type Repo2Writer struct {
	ID   string `json:"id"`
	Who  string `json:"who"`
	Kind string `json:"kind"`
	Done bool   `json:"done,omitempty"`

	// Age by the clock of the storage.
	Age time.Duration `json:"-"`
}

func (w *Repo2Writer) active() bool { return w != nil && !w.Done && w.Age < repo2WriterStale }

func (w *Repo2Writer) inUse() error {
	return fmt.Errorf("%w: a %s backup by %s", ErrRepo2InUse, w.Kind, w.Who)
}

// object sends a signed request for an object of the bucket.
func (r *S3Repo) object(ctx context.Context, c *http.Client, method, key string, body []byte) (*http.Response, []byte, error) {
	host, p := r.bucketURL()
	req, err := http.NewRequestWithContext(ctx, method, "https://"+host+strings.TrimSuffix(p, "/")+"/"+key, bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	signS3(req, body, r.Region, r.Key, r.Secret, time.Now())
	resp, err := c.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return resp, b, err
}

func (r *S3Repo) writerKey(stanza string) string {
	return strings.TrimPrefix(strings.TrimSuffix(r.Path, "/")+"/pgforge-writer/"+stanza+".json", "/")
}

// readWriter returns nil when nobody ever wrote one.
func (r *S3Repo) readWriter(ctx context.Context, c *http.Client, stanza string) (*Repo2Writer, error) {
	resp, body, err := r.object(ctx, c, http.MethodGet, r.writerKey(stanza), nil)
	if err != nil {
		return nil, err
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, nil
	default:
		return nil, fmt.Errorf("read who writes into repo2: HTTP %d: %s", resp.StatusCode, tail(string(body), 200))
	}
	var w Repo2Writer
	if err := json.Unmarshal(body, &w); err != nil {
		return nil, fmt.Errorf("read who writes into repo2: %w", err)
	}
	at, err := http.ParseTime(resp.Header.Get("Last-Modified"))
	if err != nil {
		return nil, fmt.Errorf("read who writes into repo2: %w", err)
	}
	now, err := http.ParseTime(resp.Header.Get("Date"))
	if err != nil {
		now = time.Now()
	}
	w.Age = now.Sub(at)
	return &w, nil
}

func (r *S3Repo) putWriter(ctx context.Context, c *http.Client, stanza string, w Repo2Writer) error {
	body, err := json.Marshal(w)
	if err != nil {
		return err
	}
	resp, msg, err := r.object(ctx, c, http.MethodPut, r.writerKey(stanza), body)
	if err == nil && resp.StatusCode/100 != 2 {
		err = fmt.Errorf("HTTP %d: %s", resp.StatusCode, tail(string(msg), 200))
	}
	if err != nil {
		return fmt.Errorf("tell the other servers who writes into repo2: %w", err)
	}
	return nil
}

// writerID names this agent's backups; it stays the same over restarts.
func (b *Backup) writerID() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.loadState()
	if b.state.Writer == "" {
		raw := make([]byte, 8)
		_, _ = rand.Read(raw)
		b.state.Writer = hex.EncodeToString(raw)
		b.saveState()
	}
	return b.state.Writer
}

// repo2Writer is who else writes a backup into repo2 now, nil for nobody.
func (b *Backup) repo2Writer(ctx context.Context) (*Repo2Writer, error) {
	j, err := b.job()
	if err != nil {
		return nil, err
	}
	r, err := readRepo2(b.Root, b.dir())
	if err != nil {
		return nil, err
	}
	c, err := r.client()
	if err != nil {
		return nil, err
	}
	w, err := r.readWriter(ctx, c, j.Stanza)
	if err != nil {
		return nil, err
	}
	if w.active() && w.ID != b.writerID() {
		return w, nil
	}
	return nil, nil
}

// claimRepo2 makes this server the only one that writes a backup into repo2,
// until release is called.
func (b *Backup) claimRepo2(ctx context.Context, j *render.BackupJobSpec, kind string) (release func(), err error) {
	if b.claim != nil {
		return b.claim(kind)
	}
	r, err := readRepo2(b.Root, b.dir())
	if err != nil {
		return nil, err
	}
	c, err := r.client()
	if err != nil {
		return nil, err
	}
	me := Repo2Writer{ID: b.writerID(), Who: "the backup server", Kind: kind}
	if b.onDB {
		me.Who = "a database server"
	}
	read := time.Now()
	w, err := r.readWriter(ctx, c, j.Stanza)
	if err != nil {
		return nil, fmt.Errorf("it is not known whether another server writes into repo2: %w", err)
	}
	if w.active() && w.ID != me.ID {
		return nil, w.inUse()
	}
	// Our own mark that was not ended: this agent restarted, and pgBackRest may still run.
	left := w != nil && !w.Done && w.ID == me.ID
	if w == nil || !w.Done && w.ID != me.ID {
		// An agent that restarted leaves pgBackRest running, and an older one says nothing.
		if err := b.repo2Still(ctx, j.Stanza); err != nil {
			return nil, err
		}
		read = time.Now()
		if w, err = r.readWriter(ctx, c, j.Stanza); err != nil {
			return nil, err
		}
		if w.active() && w.ID != me.ID {
			return nil, w.inUse()
		}
	}
	// Two that start together both see nobody. The later one wins; each
	// looks again after the time in which the other's object can arrive.
	pctx, cancel := context.WithDeadline(ctx, read.Add(repo2WriterSettle))
	err = r.putWriter(pctx, c, j.Stanza, me)
	cancel()
	if err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(repo2WriterSettle):
	}
	if w, err = r.readWriter(ctx, c, j.Stanza); err != nil {
		return nil, err
	}
	if w == nil || w.ID != me.ID {
		if w == nil {
			return nil, errors.New("repo2 does not keep what is written there")
		}
		return nil, w.inUse()
	}

	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		t := time.NewTicker(repo2WriterRenew)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			w, err := r.readWriter(cctx, c, j.Stanza)
			if err == nil && w != nil && w.ID != me.ID {
				err = w.inUse() // after a long silence of ours; not ours to overwrite
			} else if err == nil {
				err = r.putWriter(cctx, c, j.Stanza, me)
			}
			cancel()
			if err != nil && b.Log != nil {
				b.Log.Warn("could not renew the mark of the running backup in repo2", "err", err)
			}
		}
	}()
	return func() {
		close(stop)
		<-stopped
		cctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		w, err := r.readWriter(cctx, c, j.Stanza)
		if err != nil || w == nil || w.ID != me.ID {
			return
		}
		if left && b.repo2Still(cctx, j.Stanza) != nil {
			return // the earlier backup goes on; the mark has to protect it
		}
		done := me
		done.Done = true
		if err := r.putWriter(cctx, c, j.Stanza, done); err != nil && b.Log != nil {
			b.Log.Warn("could not remove the mark of the finished backup in repo2", "err", err)
		}
	}, nil
}

// repo2Still fails while files arrive in a backup that is not finished.
func (b *Backup) repo2Still(ctx context.Context, stanza string) error {
	ls := func(args ...string) (map[string]repoLsEntry, error) {
		out, err := b.X.Exec(ctx, "docker", b.pgbackrest(append([]string{"--repo=2", "--output=json"}, args...)...)...)
		if err != nil {
			return nil, fmt.Errorf("it is not known whether another server writes into repo2: %w", withPgbackrestError(out, err))
		}
		return parseRepoLs(out)
	}
	top, err := ls("repo-ls", "backup/"+stanza)
	if err != nil {
		return err
	}
	raw, err := b.InfoRepo(ctx, 2)
	if err != nil {
		return err
	}
	var info []infoStanza
	if err := json.Unmarshal(raw, &info); err != nil {
		return err
	}
	finished := map[string]bool{}
	for _, st := range info {
		for _, x := range st.Backup {
			if st.Name == stanza {
				finished[x.Label] = true
			}
		}
	}
	for name, e := range top {
		if e.Type == "file" || finished[name] || !backupLabelRE.MatchString(name) {
			continue
		}
		files, err := ls("--recurse", "repo-ls", "backup/"+stanza+"/"+name)
		if err != nil {
			return err
		}
		var last int64
		for _, f := range files {
			if f.Type == "file" {
				last = max(last, f.Time)
			}
		}
		if age := time.Since(time.Unix(last, 0)); age < repo2Quiet {
			return fmt.Errorf("%w: the unfinished backup %s grew %s ago. It is taken over when nothing arrives for %s", ErrRepo2InUse, name, age.Round(time.Second), repo2Quiet)
		}
	}
	return nil
}
