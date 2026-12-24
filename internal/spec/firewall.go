package spec

// Host firewall backends (plan §5b.4, §6.4).
const (
	FirewallNftables  = "nftables"
	FirewallFirewalld = "firewalld"
	// FirewallNone leaves the firewall of the server alone.
	FirewallNone = "none"
)

// FirewallOn returns the backend of one server.
func (c *Cluster) FirewallOn(s Server) string {
	if s.Firewall != "" {
		return s.Firewall
	}
	return c.Network.FirewallBackend()
}

// FirewallBackend returns the cluster's backend, nftables when unset.
func (n Network) FirewallBackend() string {
	if n.Firewall == FirewallFirewalld || n.Firewall == FirewallNone {
		return n.Firewall
	}
	return FirewallNftables
}
