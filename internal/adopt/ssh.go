package adopt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/sshx"
)

// StateDir is where the agent keeps the desired states (agent.DefaultVaultDir/state).
const StateDir = agent.DefaultVaultDir + "/state"

var stateFile = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}\.json$`)

// SSH reads a node over an SSH connection (break-glass path: a new controller
// has no agent client certificate the old CA signed).
type SSH struct {
	R sshx.Remote
}

const missingStatus = 44

// ReadFile reads a file; a missing one is os.ErrNotExist.
func (s SSH) ReadFile(ctx context.Context, path string) ([]byte, error) {
	q := sshx.Quote(path)
	out, err := s.R.Run(ctx, fmt.Sprintf("if [ -f %s ]; then cat -- %s; else exit %d; fi", q, q, missingStatus), nil)
	var re *sshx.RunError
	if errors.As(err, &re) && re.Status == missingStatus {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	return []byte(out), nil
}

// States reads every desired state file the agent keeps.
func (s SSH) States(ctx context.Context) ([]agent.ControllerState, error) {
	out, err := s.R.Run(ctx, fmt.Sprintf("if [ -d %s ]; then ls -1A -- %s; fi", sshx.Quote(StateDir), sshx.Quote(StateDir)), nil)
	if err != nil {
		return nil, err
	}
	var sts []agent.ControllerState
	for _, n := range strings.Split(strings.TrimSpace(out), "\n") {
		if !stateFile.MatchString(n) {
			continue
		}
		b, err := s.ReadFile(ctx, StateDir+"/"+n)
		if err != nil {
			return nil, err
		}
		var st agent.ControllerState
		if err := json.Unmarshal(b, &st); err != nil {
			return nil, fmt.Errorf("%s: %w", n, err)
		}
		sts = append(sts, st)
	}
	return sts, nil
}

// PatroniConfig runs patronictl show-config in the postgres container.
func (s SSH) PatroniConfig(ctx context.Context) (map[string]any, error) {
	out, err := s.R.Run(ctx, "docker exec postgres patronictl -c /etc/patroni/patroni.yml show-config", nil)
	if err != nil {
		return nil, err
	}
	cfg := map[string]any{}
	if err := yaml.Unmarshal([]byte(out), &cfg); err != nil {
		return nil, fmt.Errorf("patronictl show-config: %w", err)
	}
	return cfg, nil
}

// Close closes the connection.
func (s SSH) Close() error { return s.R.Close() }
