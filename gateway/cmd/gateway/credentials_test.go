package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/anaregdesign/hitch/gateway/internal/identity"
)

func TestOutboundGrantRequiresSameIdentityAndCorrectRole(t *testing.T) {
	f := newGatewayFixture(t, nil)
	for _, pair := range [][2]int{{0, 1}, {0, 2}, {2, 0}} {
		files := f.files
		files.Principals = slices.Clone(files.Principals)
		to, from := &files.Principals[pair[0]], files.Principals[pair[1]]
		to.CertFile, to.KeyFile = from.CertFile, from.KeyFile
		c, err := identity.Load(files, "gw-1", f.direct)
		if c != nil {
			c.Close()
		}
		if !errors.Is(err, identity.ErrInvalidCredentials) {
			t.Fatalf("%s/%s used %s/%s certificate: %v", to.Role, to.ID, from.Role, from.ID, err)
		}
	}
	files := f.files
	files.SigningKeyFile = filepath.Join(t.TempDir(), "signing.key")
	for _, key := range [][]byte{bytes.Repeat([]byte{0x42}, 31), make([]byte, 32), bytes.Repeat([]byte{0x42}, 33)} {
		if err := os.WriteFile(files.SigningKeyFile, key, 0600); err != nil {
			t.Fatal(err)
		}
		c, err := identity.Load(files, "gw-1", f.direct)
		if c != nil {
			c.Close()
		}
		if !errors.Is(err, identity.ErrInvalidCredentials) {
			t.Fatalf("accepted invalid signing key of length %d: %v", len(key), err)
		}
	}
}

func TestInvalidOperatorReplacementKeepsClientGeneration(t *testing.T) {
	f := newGatewayFixture(t, nil)
	active, err := f.creds.Rotate([32]byte{})
	if !errors.Is(err, identity.ErrGenerationMismatch) || active == [32]byte{} {
		t.Fatalf("unexpected active generation: %x, %v", active, err)
	}
	if err := os.WriteFile(f.files.Principals[2].KeyFile, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := f.creds.Rotate([32]byte{}); !errors.Is(err, identity.ErrInvalidCredentials) || got != active {
		t.Fatalf("partial credential set became active: %x, %v", got, err)
	}
	if got, err := f.creds.Rotate(active); err != nil || got != active {
		t.Fatalf("active-generation replay consulted invalid staged keys: %x, %v", got, err)
	}
	if err := f.creds.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}
