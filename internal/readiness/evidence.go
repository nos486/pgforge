package readiness

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/nos486/pgforge/internal/advisor"
	"github.com/nos486/pgforge/internal/agent"
	"github.com/nos486/pgforge/internal/chaos"
	"github.com/nos486/pgforge/internal/patroni"
	"github.com/nos486/pgforge/internal/pgconfig"
	"github.com/nos486/pgforge/internal/spec"
)

// Known is evidence that may be missing. The zero value is missing, so
// evidence nobody collected can never look like a good answer.
type Known[T any] struct {
	value T
	ok    bool
	err   string
}

// Got wraps evidence that was read.
func Got[T any](v T) Known[T] { return Known[T]{value: v, ok: true} }

// Missing says why evidence could not be read.
func Missing[T any](err error) Known[T] { return Known[T]{err: err.Error()} }

// From wraps the usual (value, error) pair.
func From[T any](v T, err error) Known[T] {
	if err != nil {
		return Missing[T](err)
	}
	return Got(v)
}

// Get returns the value and whether it was read.
func (k Known[T]) Get() (T, bool) { return k.value, k.ok }

// Err is why the value is missing.
func (k Known[T]) Err() string {
	if k.err == "" {
		return "it was not collected"
	}
	return k.err
}

// BackupSet is one finished backup in a repository.
type BackupSet struct {
	Repo     int
	Type     string // full | diff | incr
	Finished time.Time
	Damaged  bool // pgBackRest found page checksum errors in it
}

// Rollout compares the stored configuration with what was rolled out.
type Rollout struct {
	Applied int  // newest version that was rolled out, 0 when none is recorded
	LastOK  bool // the newest rollout worked
}

// Alerts are the alerts firing now. Broken counts the alert rules that did
// not run, or failed: what they watch is not known.
type Alerts struct {
	Firing, Critical, Broken int
	// Controller counts the critical alerts about the controller itself.
	Controller int
}

// FSUsage is the use of one disk.
type FSUsage = agent.FSUsage

// InternalCA is the key of the CA certificate in Evidence.Certs.
const InternalCA = "internal CA"

// Cert is a certificate on a server, or the internal CA.
type Cert struct {
	Node, Path string
	DaysLeft   int
	OK         bool // far enough from its expiry
}

// ClientProbe is the newest connection made the way an application makes it:
// through the cluster address, the load balancer and the pooler, with a write.
type ClientProbe struct {
	At time.Time
	OK bool
}

// DRDrill is the newest drill of a DR site.
type DRDrill struct {
	At time.Time
	OK bool
}

// ControllerBackup is the state of the controller's own backup.
type ControllerBackup struct {
	Configured bool
	Last       time.Time // zero when none finished
	Error      string    // of the last run
	Copies     int       // copies on other servers, -1 when not known
}

// Evidence is what the checks look at. Cluster, Version and Now are always
// set; everything read from elsewhere is Known.
type Evidence struct {
	Cluster *spec.Cluster
	Version int
	Now     time.Time

	Patroni          Known[*patroni.Cluster]
	BackupState      Known[*agent.BackupState]
	Backups          Known[[]BackupSet]
	WAL              Known[*agent.WALReport]
	Disks            map[string]Known[*agent.DiskGuardState] // by server
	Facts            map[string]Known[agent.Facts]           // by server
	Certs            map[string]Known[[]Cert]                // by server, and InternalCA
	Alerts           Known[Alerts]
	Drift            Known[*pgconfig.DriftReport]
	Rollout          Known[Rollout]
	ClientProbe      Known[ClientProbe]
	Tuning           Known[[]advisor.Suggestion]
	Drills           Known[[]chaos.Report] // newest first
	DRSites          Known[[]string]
	DRDrill          Known[*DRDrill] // nil value: none ran yet
	ControllerBackup Known[ControllerBackup]
	Conversions      Known[[]string] // tables whose conversion was left unfinished
}

// ParseBackups reads the backups of `pgbackrest info --output=json`.
func ParseBackups(raw json.RawMessage) ([]BackupSet, error) {
	var info []struct {
		Backup []struct {
			Type     string `json:"type"`
			Error    bool   `json:"error"`
			Database struct {
				Repo int `json:"repo-key"`
			} `json:"database"`
			Timestamp struct {
				Stop int64 `json:"stop"`
			} `json:"timestamp"`
		} `json:"backup"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, errors.New("the backup list could not be read")
	}
	out := []BackupSet{}
	for _, st := range info {
		for _, b := range st.Backup {
			if b.Timestamp.Stop == 0 {
				continue
			}
			out = append(out, BackupSet{Repo: max(b.Database.Repo, 1), Type: b.Type, Finished: time.Unix(b.Timestamp.Stop, 0), Damaged: b.Error})
		}
	}
	return out, nil
}
