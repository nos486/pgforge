package scram

import (
	"encoding/base64"
	"strings"
	"testing"
)

// The vector is RFC 7677's (user "user", password "pencil"): its salt and
// iteration count give these StoredKey and ServerKey values.
func TestVerifierFormat(t *testing.T) {
	v, err := Verifier("s3cret")
	if err != nil || !strings.HasPrefix(v, "SCRAM-SHA-256$4096:") || strings.Count(v, "$") != 2 {
		t.Fatalf("%q %v", v, err)
	}
	salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	got, _ := verifier("pencil", salt, 4096)
	want := "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU="
	if got != want {
		t.Fatalf("got %s", got)
	}
}
