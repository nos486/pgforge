package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/nos486/pgforge/internal/controller"
)

// cmdApply asks the controller to roll a stored cluster version out and
// follows the job until it finishes.
func cmdApply(args []string) error {
	fs := flag.NewFlagSet("apply", flag.ExitOnError)
	server := fs.String("server", "https://127.0.0.1:8443", "controller URL")
	token := fs.String("token", os.Getenv("PGFORGE_TOKEN"), "API token (or PGFORGE_TOKEN)")
	caFile := fs.String("cacert", "", "CA certificate that signed the controller's TLS certificate")
	cluster := fs.String("cluster", "", "cluster name")
	ver := fs.Int("version", 0, "stored version to apply (default: latest)")
	reason := fs.String("reason", "", "why (required, goes to the audit log)")
	fs.Parse(args)
	if *cluster == "" || *reason == "" {
		return errors.New("-cluster and -reason are required")
	}
	tc := &tls.Config{MinVersion: tls.VersionTLS12}
	if *caFile != "" {
		b, err := os.ReadFile(*caFile)
		if err != nil {
			return err
		}
		tc.RootCAs = x509.NewCertPool()
		if !tc.RootCAs.AppendCertsFromPEM(b) {
			return errors.New("invalid -cacert")
		}
	}
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: tc}, Timeout: 30 * time.Second}
	call := func(method, path string, hdr map[string]string, out any) error {
		req, err := http.NewRequest(method, *server+path, bytes.NewReader(nil))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+*token)
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := hc.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode >= 300 {
			return fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, bytes.TrimSpace(b))
		}
		return json.Unmarshal(b, out)
	}

	path := "/api/v1/clusters/" + url.PathEscape(*cluster) + "/apply"
	if *ver > 0 {
		path += "?version=" + strconv.Itoa(*ver)
	}
	var started struct {
		Job     string `json:"job"`
		Version int    `json:"version"`
	}
	if err := call(http.MethodPost, path, map[string]string{"X-PGForge-Reason": *reason}, &started); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "applying %s version %d (job %s)\n", *cluster, started.Version, started.Job)
	shown := 0
	for {
		var j controller.Job
		if err := call(http.MethodGet, "/api/v1/jobs/"+started.Job, nil, &j); err != nil {
			return err
		}
		for _, e := range j.Events[shown:] {
			node := e.Node
			if node == "" {
				node = "-"
			}
			fmt.Printf("%s  %-15s %-10s %-8s %s\n", e.Time.Local().Format("15:04:05"), e.Stage, node, e.Status, e.Detail)
		}
		shown = len(j.Events)
		if !j.Running {
			if j.Error != "" {
				return errors.New(j.Error)
			}
			fmt.Fprintf(os.Stderr, "done; primary is %s\n", j.Primary)
			return nil
		}
		time.Sleep(2 * time.Second)
	}
}
