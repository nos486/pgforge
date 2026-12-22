package main

import (
	"errors"
	"net"
	"os"
	"strings"
)

// serverAddress reads the address file the setup service of
// deploy/docker/docker-compose.yml writes: this server's address in the
// cluster network, then other names of the panel, comma-separated. It lies
// outside the state directory, so that a backup restored on another server
// does not bring the old address.
func serverAddress(path string) (ip string, names []string, err error) {
	if path == "" {
		return "", nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", nil, err
	}
	l := split(strings.TrimSpace(string(b)))
	if len(l) == 0 || net.ParseIP(l[0]) == nil {
		return "", nil, errors.New(path + ": the first entry must be an IP address of this server")
	}
	return l[0], l, nil
}

// onAddress puts ip into a listen address without a host (":5000").
func onAddress(listen, ip string) string {
	if h, p, err := net.SplitHostPort(listen); err == nil && h == "" && ip != "" {
		return net.JoinHostPort(ip, p)
	}
	return listen
}
