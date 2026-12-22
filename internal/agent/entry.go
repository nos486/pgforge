package agent

import (
	"fmt"
	"regexp"

	"github.com/nos486/pgforge/internal/spec"
)

var entryRoleRE = regexp.MustCompile("^" + spec.EntryRolePrefix + "[a-z0-9_]{1,40}$")

// entryRoleSQL makes the role with which the shared address reads the
// password verifiers of this cluster, the way pgbouncer_auth does locally.
// Without a password it closes the role again.
func entryRoleSQL(op ObjectOp) (db, sql string, err error) {
	if !entryRoleRE.MatchString(op.Name) {
		return "", "", fmt.Errorf("invalid role %q for the shared address", op.Name)
	}
	name, lit := quoteIdent(op.Name), quoteLiteral(op.Name)
	if op.Password == "" {
		return "postgres", "DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = " + lit + ") THEN\n" +
			"ALTER ROLE " + name + " NOLOGIN PASSWORD NULL;\n" +
			"REVOKE ALL ON FUNCTION pgforge.user_lookup(text) FROM " + name + ";\n" +
			"REVOKE ALL ON SCHEMA pgforge FROM " + name + ";\nEND IF; END $$;", nil
	}
	return "postgres", "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = " + lit + ") THEN CREATE ROLE " + name + "; END IF; END $$;\n" +
		"ALTER ROLE " + name + " LOGIN CONNECTION LIMIT 10 PASSWORD " + quoteLiteral(op.Password) + ";\n" +
		"GRANT CONNECT ON DATABASE postgres TO " + name + ";\n" +
		"GRANT USAGE ON SCHEMA pgforge TO " + name + ";\n" +
		"GRANT EXECUTE ON FUNCTION pgforge.user_lookup(text) TO " + name + ";", nil
}
