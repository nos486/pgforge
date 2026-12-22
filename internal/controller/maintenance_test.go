package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nos486/pgforge/internal/compat"
	"github.com/nos486/pgforge/internal/store"
)

func TestSetMaintenanceWindowKeepsTheRollout(t *testing.T) {
	st, _ := store.Open(t.TempDir())
	t.Cleanup(func() { st.Close() })
	cf, _ := compat.Load("../../compat.yaml")
	s := &Server{Store: st, Compat: cf, Token: "t0ken", Version: "test", Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	body, _ := os.ReadFile("../../examples/standard.yaml")
	req(t, "PUT", ts.URL+"/api/v1/clusters/main", body, map[string]string{"If-Match": "0", "X-PGForge-Reason": "initial"})
	ctx := context.Background()
	now := time.Now()
	if err := st.AddApply(ctx, store.Apply{Job: "j1", Cluster: "main", Version: 1, Kind: "apply", Started: now, Finished: now, OK: true}); err != nil {
		t.Fatal(err)
	}
	url := ts.URL + "/api/v1/clusters/main/maintenance"
	if resp, _ := req(t, "PUT", url, []byte(`{"windows":["sat 03:00-05:00"]}`), nil); resp.StatusCode != 400 {
		t.Fatalf("no reason: %d", resp.StatusCode)
	}
	if resp, _ := req(t, "PUT", url, []byte(`{"windows":["someday 03:00"]}`), map[string]string{"X-PGForge-Reason": "x"}); resp.StatusCode != 400 {
		t.Fatalf("bad window: %d", resp.StatusCode)
	}
	resp, out := req(t, "PUT", url, []byte(`{"windows":["sat 03:00-05:00", " "]}`), map[string]string{"X-PGForge-Reason": "renew certificates"})
	if resp.StatusCode != 200 || out["version"] != float64(2) || out["changed"] != true {
		t.Fatalf("%d %v", resp.StatusCode, out)
	}
	row, _ := st.GetCluster(ctx, "main")
	if !strings.Contains(row.Spec, "sat 03:00-05:00") || strings.Contains(row.Spec, "sun 02:00-04:00") {
		t.Fatalf("spec:\n%s", row.Spec)
	}
	applied, _, _ := st.LatestApplies(ctx)
	if applied["main"].Version != 2 {
		t.Fatalf("version 2 changes nothing on the servers and counts as rolled out: %+v", applied["main"])
	}
	if _, out := req(t, "PUT", url, []byte(`{"windows":["sat 03:00-05:00"]}`), map[string]string{"X-PGForge-Reason": "again"}); out["changed"] != false {
		t.Fatalf("%v", out)
	}
}
