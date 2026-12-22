package agent

import (
	"strings"
	"testing"
)

func TestEntryRoleSQL(t *testing.T) {
	verifier := "SCRAM-SHA-256$4096:c2FsdA==$a2V5:a2V5"
	db, q, err := ObjectSQL(ObjectOp{Op: "entry_role", Name: "pgforge_entry_small", Password: verifier})
	if err != nil || db != "postgres" || !strings.Contains(q, "GRANT EXECUTE ON FUNCTION pgforge.user_lookup(text) TO \"pgforge_entry_small\"") {
		t.Errorf("%s %s %v", db, q, err)
	}
	if _, q, err := ObjectSQL(ObjectOp{Op: "entry_role", Name: "pgforge_entry_small"}); err != nil || !strings.Contains(q, "NOLOGIN PASSWORD NULL") {
		t.Errorf("%s %v", q, err)
	}
	for _, op := range []ObjectOp{{Op: "entry_role", Name: "postgres", Password: verifier}, {Op: "entry_role", Name: "pgforge_entry_a'b"},
		{Op: "entry_role", Name: "pgforge_entry_a", Password: "plain"}, {Op: "drop_role", Name: "pgforge_entry_small"}} {
		if _, _, err := ObjectSQL(op); err == nil {
			t.Errorf("accepted %+v", op)
		}
	}
}
