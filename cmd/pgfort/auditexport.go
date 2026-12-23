package main

import (
	"flag"
	"log/slog"

	"github.com/nos486/pgforge/internal/siem"
	"github.com/nos486/pgforge/internal/store"
)

// auditExportFlags are the `serve` flags of the SIEM export (plan §14).
type auditExportFlags struct {
	syslog siem.SyslogConfig
	file   string
}

func (a *auditExportFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&a.syslog.URL, "audit-syslog", "", "ship the audit log to syslog: tls://host:6514, tcp://host:601 or udp://host:514")
	fs.StringVar(&a.syslog.CAFile, "audit-syslog-ca", "", "CA bundle that verifies the syslog server (default: system roots)")
	fs.StringVar(&a.syslog.CertFile, "audit-syslog-cert", "", "client certificate for mutual TLS to the syslog server")
	fs.StringVar(&a.syslog.KeyFile, "audit-syslog-key", "", "client key for mutual TLS to the syslog server")
	fs.StringVar(&a.syslog.ServerName, "audit-syslog-server-name", "", "name expected in the syslog server certificate (default: the url host)")
	fs.StringVar(&a.syslog.Facility, "audit-syslog-facility", "authpriv", "syslog facility of audit messages")
	fs.StringVar(&a.file, "audit-file", "", "append the audit log as JSON lines to this file")
}

// shipper returns nil when no sink is configured.
func (a *auditExportFlags) shipper(st *store.Store, log *slog.Logger) (*siem.Shipper, error) {
	var sinks []siem.Sink
	if a.syslog.URL != "" {
		s, err := siem.NewSyslog(a.syslog)
		if err != nil {
			return nil, err
		}
		sinks = append(sinks, s)
	}
	if a.file != "" {
		sinks = append(sinks, &siem.File{Path: a.file})
	}
	if len(sinks) == 0 {
		return nil, nil
	}
	for _, s := range sinks {
		log.Info("audit export enabled", "sink", s.Name(), "target", s.Target())
	}
	return &siem.Shipper{Store: st, Sinks: sinks, Log: log}, nil
}
