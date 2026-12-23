package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Controller fencing (plan §11.15, controller standby). Every controller
// has an epoch; promoting a standby controller raises it by one. The agent
// remembers the highest epoch it has seen and refuses calls from a lower
// one, so a demoted controller that comes back cannot drive the nodes even
// though it still holds the controller certificate.

// EpochHeader carries the calling controller's epoch.
const EpochHeader = "X-PGForge-Controller-Epoch"

// FencedHeader is set on a refused call: the epoch the agent follows.
const FencedHeader = "X-PGForge-Fenced-By"

// ErrFenced means the agent follows a newer controller.
var ErrFenced = errors.New("this controller is fenced: the agent follows a newer controller")

// EpochGuard keeps the highest controller epoch on disk.
type EpochGuard struct {
	// Path of the epoch file (for example /app/pgforge-agent/data/controller/epoch).
	Path string

	mu     sync.Mutex
	loaded bool
	epoch  int64
}

func (g *EpochGuard) load() error {
	if g.loaded {
		return nil
	}
	b, err := os.ReadFile(g.Path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		g.epoch = 0
	case err != nil:
		return err
	default:
		v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err != nil || v < 0 {
			return fmt.Errorf("agent: bad controller epoch file %s", g.Path)
		}
		g.epoch = v
	}
	g.loaded = true
	return nil
}

func (g *EpochGuard) store(v int64) error {
	if err := os.MkdirAll(filepath.Dir(g.Path), 0o700); err != nil {
		return err
	}
	return keep(g.Path, []byte(strconv.FormatInt(v, 10)+"\n"), 0o600)
}

// keepState replaces a state file of the agent.
func keepState(path string, raw []byte) error { return keep(path, raw, 0o640) }

// keep replaces a small file. It is on the disk before it takes the place of
// the old one: after a power cut the file would otherwise be empty, and the
// agent would have forgotten its last backups or the upgrade it is in.
func keep(path string, raw []byte, mode os.FileMode) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Current returns the highest epoch seen.
func (g *EpochGuard) Current() (int64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.load(); err != nil {
		return 0, err
	}
	return g.epoch, nil
}

// Check accepts a call from epoch e, raising the stored epoch when e is
// higher. It returns the stored epoch and whether the call may run.
func (g *EpochGuard) Check(e int64) (int64, bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.load(); err != nil {
		return 0, false, err
	}
	if e < g.epoch {
		return g.epoch, false, nil
	}
	if e > g.epoch {
		if err := g.store(e); err != nil {
			return g.epoch, false, err
		}
		g.epoch = e
	}
	return g.epoch, true, nil
}

// wrap refuses calls from an older controller. A call without the header
// (the CLI's bootstrap probe) may only read; it never raises the epoch.
func (g *EpochGuard) wrap(next http.Handler, log *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := r.Header.Get(EpochHeader)
		if h == "" {
			cur, err := g.Current()
			if err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
			if cur > 0 && r.Method != http.MethodGet && r.Method != http.MethodHead {
				w.Header().Set(FencedHeader, strconv.FormatInt(cur, 10))
				writeErr(w, http.StatusConflict, fmt.Errorf("a change without %s is refused: this node follows controller epoch %d", EpochHeader, cur))
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		e, err := strconv.ParseInt(h, 10, 64)
		if err != nil || e < 0 {
			writeErr(w, http.StatusBadRequest, errors.New("bad "+EpochHeader))
			return
		}
		before, _ := g.Current()
		cur, ok, err := g.Check(e)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if !ok {
			if log != nil {
				log.Warn("refused a call from a fenced controller", "epoch", e, "current", cur, "path", r.URL.Path)
			}
			w.Header().Set(FencedHeader, strconv.FormatInt(cur, 10))
			writeErr(w, http.StatusConflict, fmt.Errorf("controller epoch %d is fenced: this node follows epoch %d", e, cur))
			return
		}
		if cur > before && log != nil {
			log.Warn("controller epoch raised; older controllers are now refused", "epoch", cur, "previous", before)
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) epochRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/controller/epoch", func(w http.ResponseWriter, r *http.Request) {
		e, err := s.Epoch.Current()
		s.reply(w, r, "", map[string]int64{"epoch": e}, err)
	})
}

// --- controller side ---

var (
	clientEpoch atomic.Int64
	fencedHook  atomic.Pointer[func(int64)]
)

// SetControllerEpoch sets the epoch this controller process sends to every
// agent, and the function called when an agent answers that a newer
// controller exists (it must not block).
func SetControllerEpoch(epoch int64, onFenced func(newer int64)) {
	clientEpoch.Store(epoch)
	if onFenced == nil {
		fencedHook.Store(nil)
		return
	}
	fencedHook.Store(&onFenced)
}

// send runs a request with the controller epoch and reports fencing.
func (c *Client) send(req *http.Request) (*http.Response, error) {
	if e := clientEpoch.Load(); e > 0 {
		req.Header.Set(EpochHeader, strconv.FormatInt(e, 10))
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusConflict {
		if v, perr := strconv.ParseInt(resp.Header.Get(FencedHeader), 10, 64); perr == nil {
			resp.Body.Close()
			if h := fencedHook.Load(); h != nil {
				(*h)(v)
			}
			return nil, fmt.Errorf("%w (epoch %d)", ErrFenced, v)
		}
	}
	return resp, nil
}

// ControllerEpoch reads the epoch the node follows; the call itself raises
// it to this controller's epoch when that is newer.
func (c *Client) ControllerEpoch(ctx context.Context) (int64, error) {
	var out struct {
		Epoch int64 `json:"epoch"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/controller/epoch", nil, &out)
	return out.Epoch, err
}
