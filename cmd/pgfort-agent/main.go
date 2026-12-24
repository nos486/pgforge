// Command pgfort-agent runs on every node (plan §1b.3): a typed mTLS API that
// writes rendered configuration under /app and reports host facts. It accepts
// only the controller's client certificate and never runs arbitrary commands.
package main

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	_ "time/tzdata" // backup schedules run in the cluster's time zone

	"github.com/nos486/pgfort/internal/agent"
	"github.com/nos486/pgfort/internal/correlate"
	"github.com/nos486/pgfort/internal/version"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "version":
			fmt.Printf("pgfort-agent %s (%s)\n", version.Version, version.Commit)
			return
		case "facts":
			// Used by the standalone check and during bootstrap over SSH.
			_ = json.NewEncoder(os.Stdout).Encode(agent.Gather(version.Version))
			return
		}
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", ":9443", "listen address (bind to the node's internal IP)")
	certDir := flag.String("certs", "/app/pgfort-agent/config/certs", "directory with ca.crt, agent.crt, agent.key")
	hostRoot := flag.String("host-root", "/", "where the host's /etc, /proc and /sys are visible (\"/host\" in the agent container)")
	filesRoot := flag.String("files-root", "/", "root for managed files; /app must be mounted at the same path as on the host")
	nftTable := flag.String("nft-table", "pgfort", "the only nftables table the agent manages")
	vmURL := flag.String("vm-url", "http://127.0.0.1:8428", "VictoriaMetrics on this host, for the controller's metric queries (empty disables; only the controller host has one)")
	chown := flag.Bool("chown", true, "set file ownership (needs root)")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	agent.SetHostRoot(*hostRoot)
	caPEM, err := os.ReadFile(*certDir + "/ca.crt")
	if err != nil {
		return err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return errors.New("invalid ca.crt")
	}
	// The certificate is read again when a re-issue replaces the files.
	certs := &agent.CertReloader{CertFile: *certDir + "/agent.crt", KeyFile: *certDir + "/agent.key"}
	cert, err := certs.Load()
	if err != nil {
		return err
	}
	srv := &agent.Server{
		Version: version.Version,
		Log:     log,
		Files: &agent.Files{
			Root: *filesRoot, Allowed: "/app/", Chown: *chown, Keep: 10,
			History: "/app/pgfort-agent/data/config-history",
		},
		Ops: &agent.Ops{
			X:          agent.OSExec{},
			Root:       *filesRoot,
			Log:        log,
			NftTable:   *nftTable,
			RulesPath:  filepath.Join(*filesRoot, "app/pgfort-agent/config/nftables.nft"),
			BackupPath: filepath.Join(*filesRoot, "app/pgfort-agent/data/nftables.prev"),
		},
	}
	if ok, err := srv.Ops.RestoreFirewallAtStart(context.Background()); err != nil {
		log.Error("firewall not restored", "err", err)
	} else if ok {
		log.Info("confirmed firewall ruleset loaded")
	}
	srv.Vault = &agent.ControllerVault{Dir: filepath.Join(*filesRoot, "app/pgfort-agent/data/controller")}
	srv.Epoch = &agent.EpochGuard{Path: filepath.Join(*filesRoot, "app/pgfort-agent/data/controller/epoch")}
	if *vmURL != "" {
		srv.Metrics = &correlate.Client{URL: *vmURL}
	}
	srv.Guard = &agent.DiskGuard{X: agent.OSExec{}, Root: *filesRoot, Log: log}
	srv.Slots = &agent.SlotWatch{X: agent.OSExec{}, Root: *filesRoot, Log: log}
	srv.Watch = &agent.Watch{Root: *filesRoot, Roots: pool, Log: log}
	srv.Backup = &agent.Backup{X: agent.OSExec{}, Root: *filesRoot, Log: log, Hold: srv.Guard.Engaged}
	srv.Logical = &agent.Logical{B: srv.Backup}
	// A drill fault left behind by a crash or restart is undone first (plan §17).
	srv.Chaos = &agent.Chaos{X: agent.OSExec{}, Root: *filesRoot, Log: log}
	srv.Chaos.Recover(context.Background())
	srv.Monitor = &agent.Monitor{O: srv.Ops, Root: *filesRoot, Log: log}
	tlsCfg := agent.TLSConfig(*cert, pool)
	tlsCfg.Certificates, tlsCfg.GetCertificate = nil, certs.GetCertificate
	tlsCfg.GetConfigForClient = (&agent.ScrapeTrust{Base: tlsCfg, CA: caPEM, File: *certDir + "/" + agent.ScrapeCAFile, Log: log}).ConfigForClient
	hs := &http.Server{Addr: *listen, Handler: srv.Handler(), TLSConfig: tlsCfg, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
	}()
	srv.Ops.ResumeTrash()
	// The schedule exists only on the repository host; elsewhere Tick is a no-op.
	go srv.BackupLoop(ctx)
	// Table and database backups, on the servers that store them.
	go srv.Logical.Loop(ctx)
	// The disk guard works without the controller (plan §11.8).
	go srv.Guard.Loop(ctx, 30*time.Second)
	go srv.Slots.Loop(ctx, 30*time.Second)
	go srv.Monitor.Loop(ctx)
	go (&agent.WALRelief{X: agent.OSExec{}, Root: *filesRoot, Log: log}).Loop(ctx)
	go srv.Watch.Loop(ctx)
	log.Info("pgfort-agent listening", "addr", *listen, "version", version.Version)
	if err := hs.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
