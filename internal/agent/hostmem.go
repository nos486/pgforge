package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// Host memory settings that follow shared_buffers (plan §5.2): the huge page
// reservation, and the overcommit ratio that depends on it. Bootstrap writes
// them over SSH; afterwards a changed shared_buffers has to move them, or
// PostgreSQL with huge_pages=on does not start.

// HostMemoryRequest is the wanted reservation. OvercommitRatio 0 leaves the
// ratio alone (hosts that do not use vm.overcommit_memory=2).
type HostMemoryRequest struct {
	NrHugepages     int `json:"nr_hugepages"`
	OvercommitRatio int `json:"overcommit_ratio,omitempty"`
}

// HostMemory is what the kernel reports afterwards.
type HostMemory struct {
	HugePagesTotal int `json:"huge_pages_total"`
}

// hostMemoryScript runs in a throwaway privileged container: $1 huge pages,
// $2 overcommit ratio (0: leave). The values go to the kernel first and to
// the sysctl file only when the kernel could reserve them, so a reboot never
// brings back a reservation that did not work.
const hostMemoryScript = `set -eu
want="$1"; ratio="$2"
vm=/proc/sys/vm; conf=/host/sysctl.d/90-pgforge.conf
old="$(cat $vm/nr_hugepages)"
echo "$want" > $vm/nr_hugepages
got="$(cat $vm/nr_hugepages)"
if [ "$got" -lt "$want" ]; then
  echo 1 > $vm/compact_memory 2>/dev/null || true
  echo "$want" > $vm/nr_hugepages
  got="$(cat $vm/nr_hugepages)"
fi
if [ "$got" -lt "$want" ]; then
  echo "$old" > $vm/nr_hugepages
  echo "PGFORGE-HUGEPAGES short $got"; exit 0
fi
keep() {
  touch "$conf"
  if grep -q "^$1 *=" "$conf"; then sed -i "s|^$1 *=.*|$1 = $2|" "$conf"; else echo "$1 = $2" >> "$conf"; fi
}
keep vm.nr_hugepages "$want"
if [ "$ratio" -gt 0 ] && [ "$(cat $vm/overcommit_memory)" = 2 ]; then
  echo "$ratio" > $vm/overcommit_ratio
  keep vm.overcommit_ratio "$ratio"
fi
echo "PGFORGE-HUGEPAGES ok $got"
`

// SetHostMemory reserves huge pages on the host. The agent's own container
// has a read-only /proc/sys, so a short-lived container of the agent's own
// image does it; the request carries numbers only.
func (o *Ops) SetHostMemory(ctx context.Context, r HostMemoryRequest) (*HostMemory, error) {
	if r.NrHugepages < 0 || r.NrHugepages > 1<<24 {
		return nil, fmt.Errorf("nr_hugepages %d is out of range", r.NrHugepages)
	}
	if r.OvercommitRatio != 0 && (r.OvercommitRatio < 50 || r.OvercommitRatio > 95) {
		return nil, fmt.Errorf("overcommit_ratio %d is out of range", r.OvercommitRatio)
	}
	image, err := o.X.Exec(ctx, "docker", "inspect", "-f", "{{.Image}}", "pgforge-agent")
	if err != nil {
		return nil, fmt.Errorf("find the agent's image: %w", err)
	}
	out, err := o.X.Exec(ctx, "docker", "run", "--rm", "--privileged", "--network", "none",
		"-v", "/etc/sysctl.d:/host/sysctl.d", "--entrypoint", "sh", strings.TrimSpace(image),
		"-c", hostMemoryScript, "sh", strconv.Itoa(r.NrHugepages), strconv.Itoa(r.OvercommitRatio))
	if err != nil {
		return nil, err
	}
	_, res, ok := strings.Cut(out, "PGFORGE-HUGEPAGES ")
	f := strings.Fields(res)
	if !ok || len(f) < 2 {
		return nil, errors.New("unexpected output while reserving huge pages: " + strings.TrimSpace(out))
	}
	got, _ := strconv.Atoi(f[1])
	if f[0] != "ok" {
		return nil, fmt.Errorf("the kernel could reserve only %d of %d huge pages (memory is in use or fragmented); the previous reservation was put back", got, r.NrHugepages)
	}
	return &HostMemory{HugePagesTotal: got}, nil
}

func (s *Server) setHostMemory(w http.ResponseWriter, r *http.Request) {
	var req HostMemoryRequest
	if err := decode(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	out, err := s.Ops.SetHostMemory(r.Context(), req)
	s.reply(w, r, fmt.Sprintf("huge pages set to %d", req.NrHugepages), out, err)
}

// SetHostMemory reserves huge pages on the node.
func (c *Client) SetHostMemory(ctx context.Context, req HostMemoryRequest) (*HostMemory, error) {
	var out HostMemory
	return &out, c.do(ctx, http.MethodPost, "/v1/host/memory", req, &out)
}
