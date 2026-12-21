package chaos

import (
	"slices"
	"testing"
)

func TestPgRWUp(t *testing.T) {
	body := []byte("# pxname,svname,qcur,status,\n" +
		"pg_rw,FRONTEND,,OPEN,\n" +
		"pg_rw,n1,0,DOWN,\n" +
		"pg_rw,n2,0,UP,\n" +
		"pg_rw,n3,0,UP 1/2,\n" +
		"pg_ro,n1,0,UP,\n" +
		"pg_rw,BACKEND,0,UP,\n")
	if got := PgRWUp(body); !slices.Equal(got, []string{"n2", "n3"}) {
		t.Fatal(got)
	}
	if got := PgRWUp([]byte("garbage")); len(got) != 0 {
		t.Fatal(got)
	}
}
