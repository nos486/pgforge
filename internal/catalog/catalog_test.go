package catalog

import "testing"

func sample() Dump {
	return Dump{ServerVersion: "18.1", ServerVersionNum: 180001, Settings: []Setting{
		{Name: "work_mem", Context: "user", VarType: "integer", Unit: "kB", MinVal: "64", MaxVal: "2147483647"},
		{Name: "shared_buffers", Context: "postmaster", VarType: "integer", Unit: "8kB", MinVal: "16", MaxVal: "1073741823"},
		{Name: "max_connections", Context: "postmaster", VarType: "integer", MinVal: "1", MaxVal: "262143"},
		{Name: "statement_timeout", Context: "user", VarType: "integer", Unit: "ms", MinVal: "0", MaxVal: "2147483647"},
		{Name: "wal_level", Context: "postmaster", VarType: "enum", EnumVals: []string{"minimal", "replica", "logical"}},
		{Name: "jit", Context: "user", VarType: "bool"},
		{Name: "random_page_cost", Context: "user", VarType: "real", MinVal: "0", MaxVal: "1.79769e+308"},
		{Name: "block_size", Context: "internal", VarType: "integer"},
		{Name: "log_connections", Context: "superuser-backend", VarType: "string"},
	}}
}

func build(t *testing.T) *Catalog {
	m, err := Metadata()
	if err != nil {
		t.Fatal(err)
	}
	c, err := Build(sample(), m)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestBuild(t *testing.T) {
	c := build(t)
	if c.PGMajor != 18 {
		t.Fatalf("major %d", c.PGMajor)
	}
	if c.Params["work_mem"].Apply != "reload" || c.Params["shared_buffers"].Apply != "restart" || c.Params["block_size"].Apply != "readonly" || c.Params["log_connections"].Apply != "new-session" {
		t.Fatal("apply modes wrong")
	}
	if got := c.Params["max_connections"].Scopes; len(got) != 1 || got[0] != "cluster" {
		t.Fatalf("max_connections scopes %v", got)
	}
	if got := c.Params["work_mem"].Scopes; len(got) != 4 {
		t.Fatalf("work_mem scopes %v", got)
	}
	if c.Params["work_mem"].HelpFA == "" {
		t.Fatal("missing help")
	}
}

func TestCheck(t *testing.T) {
	c := build(t)
	ok := map[string]string{
		"work_mem": "64MB", "shared_buffers": "16GB", "statement_timeout": "30s",
		"wal_level": "logical", "jit": "off", "random_page_cost": "1.1", "max_connections": "300",
	}
	for k, v := range ok {
		if err := c.Check(k, v); err != nil {
			t.Errorf("%s=%s: %v", k, v, err)
		}
	}
	bad := map[string]string{
		"work_mem": "32kB", "wal_level": "archive", "jit": "maybe", "max_connections": "1.5",
		"statement_timeout": "10MB", "block_size": "16384", "nope": "1",
	}
	for k, v := range bad {
		if err := c.Check(k, v); err == nil {
			t.Errorf("%s=%s accepted", k, v)
		}
	}
}
