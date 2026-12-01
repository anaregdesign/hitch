package node

import (
	"bytes"
	"crypto/sha256"
	"testing"
)

func TestRestoreIncarnationBindsTheBackupAndOperatorInput(t *testing.T) {
	requested := bytes.Repeat([]byte{1}, 16)
	otherRequested := bytes.Repeat([]byte{2}, 16)
	digest := sha256.Sum256([]byte("verified first cut"))
	otherDigest := sha256.Sum256([]byte("verified second cut"))
	actual := restoreIncarnation(requested, digest)
	if len(actual) != 16 || !bytes.Equal(actual, restoreIncarnation(requested, digest)) {
		t.Fatal("an identical cut and operator input did not reproduce the incarnation")
	}
	for _, different := range [][]byte{requested, restoreIncarnation(otherRequested, digest), restoreIncarnation(requested, otherDigest)} {
		if bytes.Equal(actual, different) {
			t.Fatal("a different backup, operator input or ordinary bootstrap could join the restored incarnation")
		}
	}
}
