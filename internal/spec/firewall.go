package spec

// Host firewall backends (plan §5b.4, §6.4).
const (
	FirewallNftables  = "nftables"
	FirewallFirewalld = "firewalld"
)

// FirewallBackend returns the configured backend, nftables when unset.
func (n Network) FirewallBackend() string {
	if n.Firewall == FirewallFirewalld {
		return FirewallFirewalld
	}
	return FirewallNftables
}
