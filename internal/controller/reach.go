package controller

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nos486/pgforge/internal/spec"
)

// A new firewall on the controller's server can shut out the person who
// started the change: the controller still reaches its agent, so the agent's
// own confirm proves nothing about them. While such a ruleset waits for its
// confirm, the controller therefore asks for proof that the person's browser
// still gets through: a request from their address on a connection that was
// opened after the ruleset was loaded. Without it the ruleset is not
// confirmed and the agent puts the old one back.

type connOpened struct{}

// ConnContext notes when a connection was accepted. Set it as the
// http.Server's ConnContext and set Server.OperatorCheck.
func ConnContext(ctx context.Context, _ net.Conn) context.Context {
	return context.WithValue(ctx, connOpened{}, time.Now())
}

type reachWait struct {
	ip    string
	since time.Time
	ok    chan struct{}
	once  sync.Once
}

type reach struct {
	mu    sync.Mutex
	waits map[*reachWait]struct{}
}

// operatorAddr is the IPv4 address a request came from, or "" when it tells
// nothing about a firewall: a local connection, or IPv6 (the rulesets hold
// IPv4 sets only).
func operatorAddr(r *http.Request) string {
	a, err := netip.ParseAddr(clientIP(r))
	if err != nil {
		return ""
	}
	a = a.Unmap()
	if !a.Is4() || a.IsLoopback() || a.IsUnspecified() {
		return ""
	}
	return a.String()
}

// seen marks the waits a request answers. While a wait is open, answers to
// its address close the connection, so the browser's next poll has to open a
// new one through the new ruleset.
func (s *Server) seen(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.reach.mu.Lock()
		if len(s.reach.waits) > 0 {
			ip := operatorAddr(r)
			opened, known := r.Context().Value(connOpened{}).(time.Time)
			for x := range s.reach.waits {
				if x.ip != ip {
					continue
				}
				if known && opened.After(x.since) {
					x.once.Do(func() { close(x.ok) })
				} else {
					w.Header().Set("Connection", "close")
				}
			}
		}
		s.reach.mu.Unlock()
		next.ServeHTTP(w, r)
	})
}

// waitOperator waits until the address has reached the panel over a
// connection opened after now.
func (s *Server) waitOperator(ctx context.Context, ip string, within time.Duration) error {
	x := &reachWait{ip: ip, since: time.Now(), ok: make(chan struct{})}
	s.reach.mu.Lock()
	if s.reach.waits == nil {
		s.reach.waits = map[*reachWait]struct{}{}
	}
	s.reach.waits[x] = struct{}{}
	s.reach.mu.Unlock()
	defer func() {
		s.reach.mu.Lock()
		delete(s.reach.waits, x)
		s.reach.mu.Unlock()
	}()
	t := time.NewTimer(within)
	defer t.Stop()
	select {
	case <-x.ok:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return fmt.Errorf("the browser at %s that started this could not reach the panel through the new firewall within %s, so the firewall was not confirmed and this server puts the old rules back by itself. Check that the networks you manage from hold that address, keep this page open and try again", ip, within.Round(time.Second))
	}
}

// operatorConfirm is the orchestrator's check before it confirms a new
// ruleset on the controller's server. It is nil when there is nothing to
// check: the request was local, or connections are not timed.
func (s *Server) operatorConfirm(ip string) func(context.Context, spec.Server) error {
	if ip == "" || !s.OperatorCheck {
		return nil
	}
	window := s.ApplyOptions.FirewallConfirmSeconds
	if window <= 0 {
		window = 60
	}
	within := time.Duration(window)*time.Second - 15*time.Second
	if within < 5*time.Second {
		within = time.Duration(window) * time.Second / 2
	}
	return func(ctx context.Context, sv spec.Server) error {
		if !sv.Has(spec.RoleController) {
			return nil
		}
		return s.waitOperator(ctx, ip, within)
	}
}

// confirmedSpec is the version the servers run, the one whose firewall the
// operator is known to get through; nil when nothing was rolled out.
func (s *Server) confirmedSpec(ctx context.Context, name string) *spec.Cluster {
	applied, err := s.appliedVersion(ctx, name)
	if err != nil || applied <= 0 {
		return nil
	}
	v, err := s.Store.GetVersion(ctx, name, applied)
	if err != nil {
		return nil
	}
	c, _, err := parseSpec(strings.NewReader(v.Spec))
	if err != nil {
		return nil
	}
	return c
}

// operatorConfirmFor is operatorConfirm for a rollout of c: the check costs
// the person an open page, so it is left out only when c has the admin
// networks of the version the servers run. A version that was stored and
// never rolled out proves nothing about them.
func (s *Server) operatorConfirmFor(ctx context.Context, name string, c *spec.Cluster, ip string) func(context.Context, spec.Server) error {
	return s.operatorConfirmOf(ctx, name, c, s.operatorConfirm(ip))
}

// operatorConfirmOf is the rule of operatorConfirmFor for a check that
// exists already; nil when it is not needed.
func (s *Server) operatorConfirmOf(ctx context.Context, name string, c *spec.Cluster, check func(context.Context, spec.Server) error) func(context.Context, spec.Server) error {
	if check == nil {
		return nil
	}
	fwKey := shrunkSetting(c) // one setting of the controller, not of a cluster
	shrunk := ""
	if fwKey != "" {
		shrunk, _ = s.Store.Setting(ctx, fwKey)
	}
	if run := s.confirmedSpec(ctx, name); shrunk == "" && run != nil && sameNets(run.Network.AdminNets, c.Network.AdminNets) {
		return nil
	}
	if shrunk == "" {
		return check
	}
	// A removed cluster took admin networks off the shared server; the
	// first rollout that gets through with the browser settles that.
	return func(ctx context.Context, sv spec.Server) error {
		if err := check(ctx, sv); err != nil || !sv.Has(spec.RoleController) {
			return err
		}
		return s.Store.PutSetting(ctx, fwKey, "", "system")
	}
}

// shrunkSetting names the setting that remembers that a removed cluster took
// admin networks off the controller's server of c; "" without such a server.
func shrunkSetting(c *spec.Cluster) string {
	ctrl := c.With(spec.RoleController)
	if len(ctrl) == 0 {
		return ""
	}
	return "firewall-shrunk/" + ctrl[0].IP
}

// adminNetsLost are the admin networks only c brings to a controller's
// server that others share: without c the next rollout of one of the others
// takes them off its firewall.
func adminNetsLost(c *spec.Cluster, others []*spec.Cluster) []string {
	if len(others) == 0 {
		return nil
	}
	var out []string
	for _, n := range c.Network.AdminNets {
		if !slices.ContainsFunc(others, func(o *spec.Cluster) bool { return slices.Contains(o.Network.AdminNets, n) }) {
			out = append(out, n)
		}
	}
	return out
}

// sameNets reports whether two lists name the same networks.
func sameNets(a, b []string) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(slices.Compact(x), slices.Compact(y))
}
