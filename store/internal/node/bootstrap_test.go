package node

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestBootstrapDigestBindsCanonicalPlan(t *testing.T) {
	base := testBootstrapConfig(t, nil)
	reordered := testBootstrapConfig(t, map[string]string{
		"HITCH_STORE_ID": "2", "HITCH_STORE_SEEDS": "3=https://c:8443/,2=https://B:443/,1=https://A",
	})
	expected := backup.BootstrapDigest(base.Incarnation, base.SeedStores, base.InitialSplits, nil)
	if got := backup.BootstrapDigest(reordered.Incarnation, reordered.SeedStores, reordered.InitialSplits, nil); got != expected {
		t.Fatalf("equivalent seed plans or another local ID changed the bootstrap digest: %x vs %x", got, expected)
	}
	for _, change := range []map[string]string{
		{"HITCH_CLUSTER_INCARNATION": "112233445566778899aabbccddeeff00"},
		{"HITCH_STORE_SEEDS": "1=https://a,2=https://b,4=https://c:8443"},
		{"HITCH_STORE_SEEDS": "1=https://a,2=https://b,3=https://c:8444"},
		{"HITCH_STORE_SPLITS": "default:40"},
	} {
		other := testBootstrapConfig(t, change)
		if got := backup.BootstrapDigest(other.Incarnation, other.SeedStores, other.InitialSplits, nil); got == expected {
			t.Fatalf("changed input %v produced the same bootstrap digest", change)
		}
	}
	firstCut := sha256.Sum256([]byte("first verified backup"))
	secondCut := sha256.Sum256([]byte("second verified backup"))
	first := backup.BootstrapDigest(base.Incarnation, base.SeedStores, base.InitialSplits, firstCut[:])
	second := backup.BootstrapDigest(base.Incarnation, base.SeedStores, base.InitialSplits, secondCut[:])
	if first == expected || second == expected || first == second {
		t.Fatal("ordinary bootstrap and different backups share a digest")
	}
}

func TestBootstrapLayoutPrecedesMutableStoreStartup(t *testing.T) {
	cfg := testBootstrapConfig(t, nil)
	first := cfg
	if _, err := prepareBootstrap(t.Context(), &first); err != nil {
		t.Fatal(err)
	}
	markerPath := filepath.Join(cfg.DataDir, bootstrapLayoutName)
	marker := mustReadBootstrapFile(t, markerPath)
	sealPath := filepath.Join(cfg.DataDir, "BACKUP-CUT.json")
	const seal = "unmodified backup seal"
	if err := os.WriteFile(sealPath, []byte(seal), 0o600); err != nil {
		t.Fatal(err)
	}
	mismatch := cfg
	mismatch.InitialSplits = [][]byte{mvcc.PhysicalPosition("default", []byte{0x40})}
	otherStore := cfg
	otherStore.StoreID = 2
	joining := cfg
	joining.Bootstrap = false
	for _, changed := range []config.Config{mismatch, otherStore, joining} {
		if _, err := OpenContext(t.Context(), changed, nil); !errors.Is(err, errBootstrapLayout) {
			t.Fatalf("wanted a bootstrap layout rejection before opening storage, got %v", err)
		}
	}
	if _, err := os.Stat(filepath.Join(cfg.DataDir, "assignments")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("bootstrap mismatch touched Tarp assignments: %v", err)
	}
	if got := mustReadBootstrapFile(t, sealPath); string(got) != seal {
		t.Fatalf("bootstrap mismatch changed the prior backup seal: %q", got)
	}
	if _, err := prepareBootstrap(t.Context(), &cfg); err != nil || !bytes.Equal(cfg.Incarnation, first.Incarnation) {
		t.Fatalf("same-plan partial startup did not resume: %x, %v", cfg.Incarnation, err)
	}
	if got := mustReadBootstrapFile(t, markerPath); !bytes.Equal(got, marker) {
		t.Fatal("reopening replaced the existing bootstrap marker")
	}
}

func TestUnmarkedV01BootstrapRefusedWithoutTouchingData(t *testing.T) {
	cfg := testBootstrapConfig(t, nil)
	for _, name := range []string{initializedName, "BACKUP-CUT.json"} {
		if err := os.WriteFile(filepath.Join(cfg.DataDir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := OpenContext(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "unsupported legacy bootstrap directory") {
		t.Fatalf("existing bootstrap data was not explicitly rejected: %v", err)
	}
	for _, name := range []string{bootstrapLayoutName, "assignments"} {
		if _, err := os.Stat(filepath.Join(cfg.DataDir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("legacy directory received new %s state: %v", name, err)
		}
	}
	if got := mustReadBootstrapFile(t, filepath.Join(cfg.DataDir, "BACKUP-CUT.json")); string(got) != "BACKUP-CUT.json" {
		t.Fatal("legacy backup seal changed")
	}
}

func TestLegacyCheckpointLayoutRefusedBeforeOpeningStore(t *testing.T) {
	for _, legacy := range []string{`{"Format":1,"StoreID":1}`, `{"Format":3,"StoreID":1}`, `{"Format":4,"StoreID":1}`, `{"Format":6,"StoreID":1}`, `{"Format":11,"StoreID":1}`, `{"Format":12,"StoreID":1}`, `{"Format":4294967308,"StoreID":1}`} {
		cfg := testBootstrapConfig(t, nil)
		path := filepath.Join(cfg.DataDir, bootstrapLayoutName)
		if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenContext(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "unsupported Store bootstrap layout format") {
			t.Fatalf("legacy checkpoint layout %s was not rejected: %v", legacy, err)
		}
		if got := mustReadBootstrapFile(t, path); string(got) != legacy {
			t.Fatalf("legacy layout changed on rejection: %q", got)
		}
		if _, err := os.Stat(filepath.Join(cfg.DataDir, "assignments")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("legacy layout rejection opened assignments: %v", err)
		}
	}
}

func TestReplicaRejectsOtherFormatsWithoutMutation(t *testing.T) {
	for _, text := range []string{"hitch-store/12\n", "hitch-store/14\n", "hitch-store/013\n", "hitch-store/4294967309\n"} {
		dir := t.TempDir()
		marker := filepath.Join(dir, replicaFormatName)
		if err := os.WriteFile(marker, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		if err := prepareReplicaFormat(dir); err == nil {
			t.Fatalf("accepted marker %q", text)
		}
		if saved := mustReadBootstrapFile(t, marker); string(saved) != text {
			t.Fatalf("changed marker %q", text)
		}
	}
}

func TestBootstrapLayoutHasOneConcurrentPublisher(t *testing.T) {
	first := testBootstrapConfig(t, nil)
	second := first
	second.InitialSplits = [][]byte{mvcc.PhysicalPosition("default", []byte{0x40})}
	type result struct {
		incarnation []byte
		err         error
	}
	begin := make(chan struct{})
	results := make(chan result, 2)
	for _, cfg := range []config.Config{first, second} {
		go func() {
			<-begin
			_, err := prepareBootstrap(t.Context(), &cfg)
			results <- result{incarnation: cfg.Incarnation, err: err}
		}()
	}
	close(begin)
	winner, loser := <-results, <-results
	if winner.err != nil {
		winner, loser = loser, winner
	}
	if winner.err != nil || !errors.Is(loser.err, errBootstrapLayout) {
		t.Fatalf("fenced bootstrap publishers returned %v and %v", winner.err, loser.err)
	}
	saved, err := readBootstrapLayout(filepath.Join(first.DataDir, bootstrapLayoutName))
	if err != nil || saved == nil || !bytes.Equal(saved.Digest[:16], winner.incarnation) {
		t.Fatalf("bootstrap marker does not match the winning publisher: %+v, %v", saved, err)
	}
}

func TestRestoredBootstrapReopensWithoutBackupAfterInitialization(t *testing.T) {
	cfg := testBootstrapConfig(t, nil)
	restored := &restoreLayout{
		Digest: sha256.Sum256([]byte("verified v0.5 backup")),
		Splits: [][]byte{mvcc.PhysicalPosition("default", []byte{0x51}), mvcc.PhysicalPosition("secondary", nil)},
	}
	digest := backup.BootstrapDigest(cfg.Incarnation, cfg.SeedStores, restored.Splits, restored.Digest[:])
	if _, err := pinBootstrapLayout(filepath.Join(cfg.DataDir, bootstrapLayoutName), bootstrapLayout{
		Format: bootstrapLayoutFormat, StoreID: cfg.StoreID, Digest: digest, Restore: restored,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := prepareBootstrap(t.Context(), &cfg); err == nil || !strings.Contains(err.Error(), "unfinished restore") {
		t.Fatalf("incomplete restore reopened without its backup: %v", err)
	}
	if err := markInitialized(filepath.Join(cfg.DataDir, initializedName)); err != nil {
		t.Fatal(err)
	}
	explicit := cfg
	explicit.InitialSplitsExplicit = true
	if _, err := prepareBootstrap(t.Context(), &explicit); !errors.Is(err, errBootstrapLayout) {
		t.Fatalf("explicit startup splits could override a restored layout: %v", err)
	}
	if verified, err := prepareBootstrap(t.Context(), &cfg); err != nil || verified != nil || !bytes.Equal(cfg.Incarnation, digest[:16]) ||
		len(cfg.InitialSplits) != 2 || !bytes.Equal(cfg.InitialSplits[0], restored.Splits[0]) {
		t.Fatalf("reopen did not recover the pinned restored plan: %+v, %v", cfg, err)
	}
}

func testBootstrapConfig(t *testing.T, overrides map[string]string) config.Config {
	t.Helper()
	values := map[string]string{
		"HITCH_STORE_BOOTSTRAP":       "true",
		"HITCH_STORE_ID":              "1",
		"HITCH_STORE_KEYSPACE_GRANTS": "coordinator/test-coordinator=default,coordinator/test-coordinator=accounts,operator/test-operator=default",
		"HITCH_STORE_DATA_DIR":        t.TempDir(),
		"HITCH_CLUSTER_INCARNATION":   "00112233445566778899aabbccddeeff",
		"HITCH_STORE_SEEDS":           "1=https://a,2=https://b,3=https://c:8443",
		"HITCH_TLS_CERT_FILE":         "/cert.pem",
		"HITCH_TLS_KEY_FILE":          "/key.pem",
		"HITCH_TLS_CA_FILE":           "/ca.pem",
	}
	for key, value := range overrides {
		values[key] = value
	}
	cfg, err := config.Parse(nil, func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func mustReadBootstrapFile(t *testing.T, path string) []byte {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestStoreReopensRecordedStripeCountWhenOmitted(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", false, "default:6d")
	peer := f.stores[1]
	original := peer.cfg
	explicit := testBootstrapConfig(t, map[string]string{"HITCH_STORE_JOURNAL_STRIPES": "3"})
	peer.cfg.StoreJournalStripes = explicit.StoreJournalStripes
	f.start(1)
	f.stop(peer)
	peer.cfg = original
	f.start(1)
	f.stop(peer)
	mismatch := original
	mismatch.StoreJournalStripes = 1
	if n, err := OpenContext(f.ctx, mismatch, peer.credentials); err == nil {
		n.Close()
		t.Fatal("accepted explicit single writer on a three-stripe Store")
	} else if !strings.Contains(err.Error(), "cannot open with 1") {
		t.Fatalf("expected layout mismatch, got %v", err)
	}
}
