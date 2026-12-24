package main

import (
	"crypto/ed25519"
	"crypto/tls"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nos486/pgforge/internal/bundle"
	"github.com/nos486/pgforge/internal/ca"
	"github.com/nos486/pgforge/internal/controller"
	"github.com/nos486/pgforge/internal/registry"
)

// bundleStore wires bundle uploads (DATA/bundles), the trusted signing keys
// (-bundle-keys, default DATA/bundle-keys/*.pub) and the internal registry,
// which presents a certificate of the internal CA.
func bundleStore(dataDir, keyList, registryURL, user, passFile string, root *ca.CA) (*controller.Bundles, error) {
	var files []string
	if keyList == "" {
		files, _ = filepath.Glob(filepath.Join(dataDir, "bundle-keys", "*.pub"))
	} else {
		for _, f := range strings.Split(keyList, ",") {
			if f = strings.TrimSpace(f); f != "" {
				files = append(files, f)
			}
		}
	}
	var keys []ed25519.PublicKey
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		k, err := bundle.DecodePublicKey(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		keys = append(keys, k)
	}
	b := &controller.Bundles{Dir: filepath.Join(dataDir, "bundles"), Keys: keys}
	if err := os.MkdirAll(b.Dir, 0o700); err != nil {
		return nil, err
	}
	if registryURL == "" {
		return b, nil
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: root.Pool(), MinVersion: tls.VersionTLS12},
		ResponseHeaderTimeout: 5 * time.Minute}
	b.Registry = &registry.Client{Base: registryURL, HTTP: &http.Client{Transport: tr}, Username: user}
	if passFile != "" {
		p, err := os.ReadFile(passFile)
		if err != nil {
			return nil, err
		}
		b.Registry.Password = strings.TrimSpace(string(p))
	}
	return b, nil
}
