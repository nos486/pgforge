# SELinux and firewalld on RHEL

Plan §5b.3 and §5b.4. Both are supported on RHEL 8.10 and RHEL 9 (and Rocky/Alma).
PgFort never disables SELinux and never stops, starts or reconfigures firewalld.

## SELinux (enforcing)

The Prerequisites Doctor reads `/sys/fs/selinux/enforce` and requires
`container-selinux` and `policycoreutils-python-utils`. The Standards step then:

- labels `/app(/.*)?` as `container_file_t` once, so a directory shared by two
  containers (for example pgBackRest and PostgreSQL) needs no `:Z` relabel;
- labels Docker's data-root `/app/docker/data` like `/var/lib/docker`
  (`semanage fcontext -e`), because image layers must not be `container_file_t`;
- turns on `selinux-enabled` in `/etc/docker/daemon.json`, so every container runs
  confined as `container_t` (the agent alone runs with `label=disable`, because it
  drives Docker and the host firewall);
- loads `/etc/pgfort/selinux/pgfort.cil` with `semodule -i` when the node needs it:
  Patroni's `/dev/watchdog` on DB nodes, VRRP and VIP management for keepalived on
  load balancers. Nodes that need neither get no module (a stale one is removed);
- sets `virt_use_nfs` or `virt_use_samba` only when a data directory is on NFS or
  CIFS, which cannot carry SELinux labels.

During bootstrap, after the agent image is on the node, a throwaway confined
container (no network) writes to every service directory under `/app`, and
`ausearch -m AVC,USER_AVC -ts recent` is searched for `container_t` denials. A
failed write or any denial fails the bootstrap with the audit lines.

## firewalld

Choose the backend in the wizard (Network step) or in the spec:

```yaml
network:
  firewall: firewalld   # default: nftables
```

When not every server runs firewalld (often the controller), a server can name
its own backend:

```yaml
servers:
  - {name: ctl, ip: 10.0.0.5, roles: [controller], firewall: nftables}
```

`firewall: none` leaves the firewall alone: PgFort adds, removes and checks no
rule, and only takes back rules of its own from before. See
[servers that already run something](servers-in-use.md#the-firewall).

With `firewalld`, each node gets `/app/pgfort-agent/config/firewalld.xml`
instead of `nftables.nft`. It is a firewalld **policy** named `pgfort`
(firewalld 0.9 or later): ingress zone `ANY`, egress zone `HOST`, priority
`-100`, so it runs before the zones. It accepts the sources of the port matrix
(§6.2) and then drops and logs (5/s) everything else on PgFort's own ports.
SSH, ICMP and every other port stay with the organization's zones.

On the controller, open the panel (443) for the admin network by hand until that
server is bootstrapped; the installer prints the command. The policy then does
it for `admin_nets`.

The bootstrap loads the first policy (unless there is one), because the zones
would block the agent's port. After that, Apply works like the nftables backend:

1. The agent checks the file, keeps the current `/etc/firewalld/policies/pgfort.xml`
   (if any), writes the new one and reloads firewalld over the system bus.
2. If firewalld does not report the `pgfort` policy after the reload, the
   previous file comes back at once.
3. The controller confirms over a new connection; without a confirmation within
   60 seconds the previous policy returns and firewalld is reloaded again.

A leftover `inet pgfort` nftables table from the other backend is removed (and
restored on rollback), because its drop policy would still filter next to firewalld.

The Doctor fails when `network.firewall` is `nftables` while firewalld runs
(both would filter), or `firewalld` while firewalld is stopped or older than 0.9.

Note: a firewalld reload also drops rules that were added at runtime only
(`firewall-cmd` without `--permanent`). Keep the organization's rules permanent.
