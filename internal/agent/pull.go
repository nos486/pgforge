package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Image pulls. Over a poor link an image takes hours, so a pull does not hang
// on one HTTP call: the agent goes on by itself, starts again after a cut, and
// the controller asks how it goes.

const (
	pullLimit    = 24 * time.Hour
	pullAttempts = 30
)

var pullPause = 20 * time.Second // between attempts; tests shorten it

// PullState is the state of a started pull.
type PullState struct {
	State   string    `json:"state"` // running | done | failed
	Image   string    `json:"image,omitempty"`
	Attempt int       `json:"attempt,omitempty"`
	Error   string    `json:"error,omitempty"` // of the last attempt
	Started time.Time `json:"started"`

	ended time.Time
}

type pullRuns struct {
	mu   sync.Mutex
	runs map[string]*PullState
}

// PullImages starts the pull of these images, or says how it goes. The outcome
// is told once; after a failure the next call starts again. A caller that is
// new to the pull does not get the failure of one that did not wait for it.
func (o *Ops) PullImages(r PullRequest) (PullState, error) {
	for _, ref := range r.Images {
		if !imageRefRE.MatchString(ref) {
			return PullState{}, fmt.Errorf("invalid image reference %q", ref)
		}
	}
	key := strings.Join(r.Images, " ")
	o.pulls.mu.Lock()
	defer o.pulls.mu.Unlock()
	if st := o.pulls.runs[key]; st != nil && !(r.First && st.stale()) {
		if st.State != "running" {
			delete(o.pulls.runs, key)
		}
		return *st, nil
	}
	if o.pulls.runs == nil {
		o.pulls.runs = map[string]*PullState{}
	}
	st := &PullState{State: "running", Started: time.Now().UTC()}
	o.pulls.runs[key] = st
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), pullLimit)
		defer cancel()
		err := o.pullPatiently(ctx, r.Images, func(f func(*PullState)) {
			o.pulls.mu.Lock()
			defer o.pulls.mu.Unlock()
			f(st)
		})
		o.pulls.mu.Lock()
		defer o.pulls.mu.Unlock()
		st.State, st.Error, st.ended = "done", "", time.Now()
		if err != nil {
			st.State, st.Error = "failed", err.Error()
		}
	}()
	return *st, nil
}

// stale: the next job has to pull again. An image can be gone some time after
// a pull that nobody waited for.
func (st *PullState) stale() bool {
	return st.State == "failed" || st.State == "done" && time.Since(st.ended) > pullSilence
}

func (o *Ops) pullPatiently(ctx context.Context, images []string, set func(func(*PullState))) error {
	for _, ref := range images {
		for n := 1; ; n++ {
			set(func(st *PullState) { st.Image, st.Attempt = ref, n })
			err := o.pullOne(ctx, ref)
			if err == nil {
				break
			}
			if n == pullAttempts || !worthRetrying(err) || ctx.Err() != nil {
				return err
			}
			set(func(st *PullState) { st.Error = err.Error() })
			select {
			case <-ctx.Done():
				return err
			case <-time.After(pullPause):
			}
		}
	}
	return nil
}

// worthRetrying tells a cut link from an answer that stays the same.
func worthRetrying(err error) bool {
	msg := strings.ToLower(err.Error())
	for _, final := range []string{"manifest unknown", "not found", "denied", "unauthorized", "invalid reference", "no space left", "x509", "no matching manifest", "cannot connect to the docker daemon"} {
		if strings.Contains(msg, final) {
			return false
		}
	}
	return true
}

// pullOne pulls an image unless the server has it. Only a reference with a
// digest says what the image is; a tag may have moved in the registry.
func (o *Ops) pullOne(ctx context.Context, ref string) error {
	if name, digest, ok := strings.Cut(ref, "@"); ok {
		if i := strings.LastIndex(name, ":"); i > strings.LastIndex(name, "/") {
			name = name[:i]
		}
		out, err := o.X.Exec(ctx, "docker", "image", "inspect", "-f", "{{range .RepoDigests}}{{println .}}{{end}}", ref)
		if err == nil && strings.Contains(out, name+"@"+digest) {
			return nil
		}
	}
	_, err := o.X.Exec(ctx, "docker", "pull", "--quiet", ref)
	return err
}

func (s *Server) pullImages(w http.ResponseWriter, r *http.Request) {
	var req PullRequest
	if err := decode(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	req.First = r.URL.Query().Has("first")
	st, err := s.Ops.PullImages(req)
	s.reply(w, r, "", st, err)
}

// pullSilence is how long the server may be unreachable while it pulls. The
// pull goes on there meanwhile.
const pullSilence = 30 * time.Minute

// Pull makes the node fetch images and waits for it, however long it takes.
func (c *Client) Pull(ctx context.Context, images []string) error {
	wait := 100 * time.Millisecond
	var answered time.Time
	first := "?first" // in the address: agents refuse a body field that they do not know
	for {
		var st PullState
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := c.do(cctx, http.MethodPost, "/v1/images/fetch"+first, PullRequest{Images: images}, &st)
		cancel()
		first = ""
		var lost *url.Error
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil && strings.Contains(err.Error(), "404 Not Found"):
			// An agent from before this: one call, at most 15 minutes.
			var out map[string]int
			return c.do(ctx, http.MethodPost, "/v1/images/pull", PullRequest{Images: images}, &out)
		case errors.As(err, &lost) && !answered.IsZero() && time.Since(answered) < pullSilence:
		case err != nil:
			return err
		case st.State == "done":
			return nil
		case st.State == "failed":
			return errors.New(st.Error)
		default:
			answered = time.Now()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait = min(wait*2, 10*time.Second)
	}
}
