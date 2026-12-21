package totp

import (
	"strings"
	"testing"
	"time"
)

// RFC 6238 appendix B, SHA-1, truncated to 6 digits.
func TestRFC6238(t *testing.T) {
	secret := []byte("12345678901234567890")
	for ts, want := range map[int64]string{59: "287082", 1111111109: "081804", 1111111111: "050471", 1234567890: "005924", 2000000000: "279037", 20000000000: "353130"} {
		if got := Code(secret, time.Unix(ts, 0)); got != want {
			t.Errorf("%d: %s want %s", ts, got, want)
		}
	}
	now := time.Unix(1234567890, 0)
	if _, ok := Verify(secret, Code(secret, now.Add(-30*time.Second)), now); !ok {
		t.Fatal("previous step must be accepted")
	}
	if _, ok := Verify(secret, Code(secret, now.Add(-90*time.Second)), now); ok {
		t.Fatal("old code accepted")
	}
	if u := URI("PGForge", "alice", secret); !strings.HasPrefix(u, "otpauth://totp/PGForge:alice?") || !strings.Contains(u, "secret=GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ") {
		t.Fatal(u)
	}
}
