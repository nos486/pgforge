package agent

import (
	"context"
	"strings"
	"testing"
)

func TestParseTrial(t *testing.T) {
	ok := parseTrial("PGFORGE-TRIAL ok\nplpgsql 1.0\nhttp 1.7\n")
	if !ok.OK || ok.Versions["http"] != "1.7" {
		t.Fatalf("%+v", ok)
	}
	for out, want := range map[string]ExtensionTrialResult{
		"PGFORGE-TRIAL create pg_squeeze\nERROR:  pg_squeeze must be loaded via shared_preload_libraries":    {Stage: "create", Extension: "pg_squeeze", NeedsPreload: true},
		"PGFORGE-TRIAL create http\nERROR:  could not load library: libcurl.so.4: cannot open shared object": {Stage: "create", Extension: "http"},
		"PGFORGE-TRIAL start\nFATAL:  could not access file \"x\" shared_preload_libraries":                  {Stage: "start"},
		"docker: no such image": {Stage: "unknown"},
	} {
		r := parseTrial(out)
		if r.OK || r.Stage != want.Stage || r.Extension != want.Extension || r.NeedsPreload != want.NeedsPreload {
			t.Errorf("%q: %+v", out, r)
		}
	}
}

func TestExtensionTrialRefusesBadInput(t *testing.T) {
	o := &Ops{}
	good := ExtensionTrialRequest{Image: "registry:5000/pgforge/postgres:18.7", PGBin: "/usr/lib/postgresql/18/bin", Extensions: []string{"http"}}
	for name, f := range map[string]func(*ExtensionTrialRequest){
		"image":     func(r *ExtensionTrialRequest) { r.Image = "--privileged" },
		"bin":       func(r *ExtensionTrialRequest) { r.PGBin = "/usr/lib/../../bin" },
		"extension": func(r *ExtensionTrialRequest) { r.Extensions = []string{`x"; DROP`} },
		"parameter": func(r *ExtensionTrialRequest) { r.Params = map[string]string{"a b": "c"} },
	} {
		r := good
		f(&r)
		if _, err := o.ExtensionTrial(context.Background(), r); err == nil || !strings.Contains(err.Error(), "invalid") {
			t.Errorf("%s: %v", name, err)
		}
	}
}
