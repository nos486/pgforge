package spec

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// DefaultMemberSlotsTTL is how long Patroni keeps the replication slot of a
// member that left the DCS (a cut network, a stopped server). The WAL it
// keeps is bounded by max_slot_wal_keep_size, not by this time, so it only
// has to be longer than any outage a replica should survive.
const DefaultMemberSlotsTTL = "24h"

// Promotable reports whether the server may become primary automatically.
func (s Server) Promotable() bool {
	return !s.NoFailover && !s.WeakNetwork && s.ReadServer == nil && s.FailoverPriority >= 0
}

// SyncEligible reports whether the server may confirm commits as a
// synchronous standby.
func (s Server) SyncEligible() bool { return !s.NoSync && !s.WeakNetwork && s.ReadServer == nil }

// SyncCandidates counts the database servers that may be a synchronous
// standby, the current primary included: below 2 there is never one.
func (c *Cluster) SyncCandidates() int {
	n := 0
	for _, s := range c.With(RoleDB) {
		if s.SyncEligible() {
			n++
		}
	}
	return n
}

// HasArchive reports whether the cluster ships its WAL to a repository.
func (c *Cluster) HasArchive() bool { return len(c.With(RoleRepo)) > 0 }

// ParsePatroniTime parses a Patroni time setting such as 30min, 24h or 90
// (seconds).
func ParsePatroniTime(v string) (time.Duration, error) {
	v = strings.TrimSpace(v)
	i := 0
	for i < len(v) && v[i] >= '0' && v[i] <= '9' {
		i++
	}
	n, err := strconv.ParseInt(v[:i], 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%q is not a time such as 30min or 24h", v)
	}
	unit, ok := map[string]time.Duration{"": time.Second, "s": time.Second, "min": time.Minute, "h": time.Hour, "d": 24 * time.Hour}[strings.TrimSpace(v[i:])]
	if !ok {
		return 0, fmt.Errorf("%q is not a time: use s, min, h or d", v)
	}
	return time.Duration(n) * unit, nil
}

// validateReplication checks the settings that decide what a slow or cut
// network does to the cluster.
func (c *Cluster) validateReplication(add func(Severity, string, string, ...any)) {
	for _, s := range c.Servers {
		if s.WeakNetwork && !s.Has(RoleDB) {
			add(Blocker, "replication.weak", "%s: weak_network is for database servers", s.Name)
		}
	}
	if r := c.Replication; r.SynchronousMode != "off" && len(c.With(RoleDB)) > 1 && c.SyncCandidates()-1 < r.SynchronousNodes {
		if r.SynchronousStrict {
			add(Blocker, "replication.sync", "synchronous_mode_strict needs %d synchronous standby(s), but nosync, weak_network and read servers leave %d: every write would wait forever", r.SynchronousNodes, max(0, c.SyncCandidates()-1))
		} else {
			add(Warning, "replication.sync", "nosync, weak_network and read servers leave too few servers for a synchronous standby: commits are not confirmed by a second server, and a failover can lose the last ones")
		}
	}
	etcd, weak := c.With(RoleEtcd), 0
	for _, s := range etcd {
		if s.WeakNetwork {
			weak++
		}
	}
	if weak > 0 && weak*2 >= len(etcd) {
		add(Warning, "replication.etcd", "%d of %d etcd members are behind a weak network: when it is cut, the rest has no quorum and the cluster cannot fail over", weak, len(etcd))
	}
	ttl, err := ParsePatroniTime(c.Patroni.MemberSlotsTTL)
	switch {
	case err != nil:
		add(Blocker, "replication.slots", "patroni.member_slots_ttl: %v", err)
	case ttl < 6*time.Hour && len(c.With(RoleDB)) > 1:
		add(Warning, "replication.slots", "patroni.member_slots_ttl is %s: a replica that is unreachable for longer loses its WAL even below max_slot_wal_keep_size; %s is the default", c.Patroni.MemberSlotsTTL, DefaultMemberSlotsTTL)
	}
}
