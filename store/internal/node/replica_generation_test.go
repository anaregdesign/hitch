package node

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadyReplicaRequiresPublishedStateGeneration(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", false, "default:6d")
	peer := f.stores[1]
	f.start(1)
	f.stop(peer)
	path := filepath.Join(peer.cfg.DataDir, "state-2", "CURRENT")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if n, err := OpenContext(f.ctx, peer.cfg, peer.credentials); err == nil {
		n.Close()
		t.Fatal("reinitialized ready replica without CURRENT")
	} else if !strings.Contains(err.Error(), "CURRENT") {
		t.Fatalf("unrelated startup error: %v", err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed startup recreated CURRENT: %v", err)
	}
}
