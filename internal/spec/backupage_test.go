package spec

import (
	"testing"
	"time"
)

func TestBackupAges(t *testing.T) {
	const day = 24 * time.Hour
	c := &Cluster{}
	c.Backup.FullSchedule, c.Backup.DiffSchedule, c.Backup.RestoreTestSchedule = "0 1 * * 0", "0 1 * * 1-6", "0 4 * * 3"
	if a := c.BackupAges(); a != (BackupAges{Any: 26 * time.Hour, Full: 8 * day, RestoreTest: 14 * day}) {
		t.Errorf("defaults: %+v", a)
	}
	c.Backup.FullSchedule, c.Backup.DiffSchedule, c.Backup.RestoreTestSchedule = "0 1 1 * *", "0 1 * * 3", "0 4 1 * *"
	if a := c.BackupAges(); a != (BackupAges{Any: 7*day + 2*time.Hour, Full: 32 * day, RestoreTest: 38 * day}) {
		t.Errorf("monthly: %+v", a)
	}
	c.Backup.DiffSchedule, c.Backup.RestoreTestSchedule = "off", "off"
	limit := 3600.0
	c.Monitoring.Alerts = map[string]AlertOverride{"BackupFullTooOld": {Threshold: &limit}}
	if a := c.BackupAges(); a != (BackupAges{Any: 31*day + 2*time.Hour, Full: time.Hour, RestoreTest: 14 * day}) {
		t.Errorf("override: %+v", a)
	}
}
