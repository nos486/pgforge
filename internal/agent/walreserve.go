package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
)

// The WAL reserve is a file that only takes up space on the disk of pg_wal
// (plan §11.8). PostgreSQL stops on a full WAL disk and needs a little room to
// start again: removing the reserve gives it that room. The disk guard creates
// it while the disk has space; only a person removes it.
const (
	walReserveMax = 2 << 30
	walReserveMin = 64 << 20
	// walReserveBelow is the used ratio, with the reserve, up to which it is made.
	walReserveBelow = 0.70
)

// WALReserve is the reserve file of a database server.
type WALReserve struct {
	Path string `json:"path"`
	// Bytes is 0 when there is no reserve; Missing then says why.
	Bytes   int64  `json:"bytes"`
	Missing string `json:"missing,omitempty"`
}

// keepReserve looks at the reserve and creates a missing one while the disk
// has room. u is the disk of the WAL mount.
func keepReserve(root string, loc WALLocation, u FSUsage) *WALReserve {
	path := filepath.Join(root, BallastPath)
	r := &WALReserve{Path: "/" + BallastPath}
	if fi, err := os.Stat(path); err == nil {
		r.Bytes = fi.Size()
		return r
	}
	size := int64(min(u.SizeBytes/20, walReserveMax)) &^ (1<<20 - 1)
	switch {
	case loc.InData && loc.OtherDisk:
		r.Missing = "pg_wal is not on the WAL disk"
		return r
	case loc.Dir == "/"+walDir:
		// pg_wal is the mount itself; a strange file does not belong in it.
		r.Missing = "pg_wal is the top directory of the WAL disk"
		return r
	case size < walReserveMin:
		r.Missing = "the WAL disk is too small"
		return r
	case u.UsedRatio+float64(size)/float64(u.SizeBytes) > walReserveBelow:
		r.Missing = fmt.Sprintf("it is created when the WAL disk is less than %.0f%% full", 100*walReserveBelow)
		return r
	}
	if err := makeReserve(path, size); err != nil {
		r.Missing = err.Error()
		return r
	}
	r.Bytes = size
	return r
}

func makeReserve(path string, size int64) error {
	tmp := path + ".new"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	err = fallocate(f, size)
	if err = errors.Join(err, f.Close()); err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

// FreeReserve removes the reserve and returns the bytes it held.
func (g *DiskGuard) FreeReserve() (int64, error) {
	path := filepath.Join(g.Root, BallastPath)
	fi, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, errors.New("there is no WAL reserve on this server")
	}
	if err != nil {
		return 0, err
	}
	if err := os.Remove(path); err != nil {
		return 0, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.state.Reserve != nil {
		g.state.Reserve = &WALReserve{Path: g.state.Reserve.Path, Missing: "removed by a person"}
	}
	return fi.Size(), nil
}

func (s *Server) walReserveRoutes(mux *http.ServeMux) {
	mux.HandleFunc("DELETE /v1/pg/wal/reserve", func(w http.ResponseWriter, r *http.Request) {
		if s.Guard == nil {
			writeErr(w, http.StatusNotFound, errors.New("the disk guard is not running on this node"))
			return
		}
		n, err := s.Guard.FreeReserve()
		if err == nil {
			s.Log.Warn("WAL reserve removed", "bytes", n, "peer", peerCN(r))
		}
		s.reply(w, r, "", map[string]int64{"freed_bytes": n}, err)
	})
}

// FreeWALReserve removes the node's WAL reserve and returns the freed bytes.
func (c *Client) FreeWALReserve(ctx context.Context) (int64, error) {
	var out struct {
		Freed int64 `json:"freed_bytes"`
	}
	err := c.do(ctx, http.MethodDelete, "/v1/pg/wal/reserve", nil, &out)
	return out.Freed, err
}
