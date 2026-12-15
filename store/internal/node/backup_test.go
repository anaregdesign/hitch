package node

import (
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestStreamingRestoreRejectsPreviousManifestBeforeOpeningStore(t *testing.T) {
	source := t.TempDir()
	writeOnlineCut(t, source, 2, 8)
	cut, err := backup.Load(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	cut.Manifest.Format = 5
	data, err := json.Marshal(cut.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteRestoreFile(t, filepath.Join(source, "manifest.json"), data)
	cfg := testBootstrapConfig(t, map[string]string{"HITCH_STORE_RESTORE_BACKUP_DIR": source})
	if _, err := OpenContext(t.Context(), cfg, offlineRestoreCredentials(t)); err == nil || !strings.Contains(err.Error(), "unsupported or incomplete cluster backup manifest") {
		t.Fatalf("expected previous manifest rejection, got %v", err)
	}
	if entries, err := os.ReadDir(cfg.DataDir); err != nil || len(entries) != 0 {
		t.Fatalf("manifest rejection touched the Store: %v, %v", entries, err)
	}
}

func TestStreamingRestoreRequiresBackupID(t *testing.T) {
	source := t.TempDir()
	writeOnlineCut(t, source, 2, 8)
	path := filepath.Join(source, "manifest.json")
	var manifest map[string]json.RawMessage
	if err := json.Unmarshal(mustReadBootstrapFile(t, path), &manifest); err != nil {
		t.Fatal(err)
	}
	delete(manifest, "BackupID")
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteRestoreFile(t, path, data)
	if _, err := backup.Load(t.Context(), source); err == nil {
		t.Fatal("accepted a manifest without the online backup ID")
	}
}

func TestStreamingRestoreResumesBeforeRaft(t *testing.T) {
	source := t.TempDir()
	writeOnlineCut(t, source, 2, 8)
	cfg := testBootstrapConfig(t, map[string]string{"HITCH_STORE_RESTORE_BACKUP_DIR": source})
	credentials := offlineRestoreCredentials(t)

	change := filepath.Join(source, "shard-4.bin")
	original, modified := changeFixtureTimestamp(t, change)
	mustWriteRestoreFile(t, change, modified)
	if _, err := OpenContext(t.Context(), cfg, credentials); err == nil || !strings.Contains(err.Error(), "does not match its manifest") {
		t.Fatalf("last shard's corrupt artifact did not reject startup: %v", err)
	}
	if entries, err := os.ReadDir(cfg.DataDir); err != nil || len(entries) != 0 {
		t.Fatalf("verification failure touched the Store: %v, %v", entries, err)
	}
	mustWriteRestoreFile(t, change, original)

	if err := os.Remove(change); err != nil {
		t.Fatal(err)
	}
	if _, err := backup.Load(t.Context(), source); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verified cut with a missing shard: %v", err)
	}
	for _, invalid := range [][]byte{original[:len(original)-1], append(bytes.Clone(original), 0)} {
		mustWriteRestoreFile(t, change, invalid)
		if _, err := backup.Load(t.Context(), source); err == nil || !strings.Contains(err.Error(), "unexpected size") {
			t.Fatalf("verified cut with a %d-byte size mismatch: %v", len(invalid)-len(original), err)
		}
	}
	mustWriteRestoreFile(t, change, original)

	prepared := cfg
	if _, err := prepareBootstrap(t.Context(), &prepared); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(cfg.DataDir, "state-3")
	mustWriteRestoreFile(t, blocked, nil)
	if _, err := OpenContext(t.Context(), cfg, credentials); err == nil || !strings.Contains(err.Error(), "stage restored shard 3") {
		t.Fatalf("blocked second shard did not interrupt startup: %v", err)
	}
	for _, name := range []string{initializedName, "catalog", "raft-1", "raft-2", "state-4"} {
		if _, err := os.Stat(filepath.Join(cfg.DataDir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("interrupted restore published %s: %v", name, err)
		}
	}
	first := filepath.Join(cfg.DataDir, "state-2")
	current := mustReadBootstrapFile(t, filepath.Join(first, "CURRENT"))
	orphan := filepath.Join(first, "state-restore-interrupted")
	if err := os.Mkdir(orphan, 0o700); err != nil {
		t.Fatal(err)
	}
	withoutCut := cfg
	withoutCut.RestoreBackupDir = ""
	if _, err := OpenContext(t.Context(), withoutCut, credentials); err == nil || !strings.Contains(err.Error(), "unfinished restore") {
		t.Fatalf("interrupted restore could reopen without its cut: %v", err)
	}
	if err := os.Remove(blocked); err != nil {
		t.Fatal(err)
	}
	openAndCloseRestore(t, cfg, credentials)
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("restart did not prune an unreferenced generation: %v", err)
	}
	if got := mustReadBootstrapFile(t, filepath.Join(first, "CURRENT")); !bytes.Equal(current, got) {
		t.Fatalf("restart rewrote an already staged generation: %q -> %q", current, got)
	}
	openAndCloseRestore(t, withoutCut, credentials)
}

func TestStreamingRestoreRechecksBytesBeforePublication(t *testing.T) {
	source := t.TempDir()
	writeOnlineCut(t, source, 2, 8)
	cut, err := backup.Load(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	route := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: []byte("fresh")},
		Range:  cut.Manifest.Shards[0].Route.Range,
	}
	dir := t.TempDir()
	data, err := mvcc.Open(dir, route.Target, route.Range, telemetry.TarpDatabase{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := data.Close(); err != nil {
			t.Error(err)
		}
	}()
	before := mustReadBootstrapFile(t, filepath.Join(dir, "CURRENT"))
	file := filepath.Join(source, "shard-2.bin")
	original, modified := changeFixtureTimestamp(t, file)
	mustWriteRestoreFile(t, file, modified)
	if err := cut.RestoreShard(t.Context(), 0, data, route); err == nil || !strings.Contains(err.Error(), "does not match its manifest") {
		t.Fatalf("changed image was accepted after verification: %v", err)
	}
	if got := mustReadBootstrapFile(t, filepath.Join(dir, "CURRENT")); !bytes.Equal(before, got) {
		t.Fatalf("changed image replaced CURRENT: %q", got)
	}
	if pending, err := filepath.Glob(filepath.Join(dir, "state-restore-*")); err != nil || len(pending) != 0 {
		t.Fatalf("rejected import left a staged generation: %v, %v", pending, err)
	}
	mustWriteRestoreFile(t, file, original)
	if err := cut.RestoreShard(t.Context(), 0, data, route); err != nil {
		t.Fatal(err)
	}
}

func TestStreamingRestoreBudget(t *testing.T) {
	size := os.Getenv("HITCH_TEST_RESTORE_MIB_PER_SHARD")
	if size == "" {
		t.Skip("set HITCH_TEST_RESTORE_MIB_PER_SHARD to measure the three-shard startup")
	}
	mib, err := strconv.Atoi(size)
	if err != nil || mib < 1 || mib > 128 {
		t.Fatal("HITCH_TEST_RESTORE_MIB_PER_SHARD must be between 1 and 128")
	}
	source := t.TempDir()
	payload := writeOnlineCut(t, source, 2*mib, mvcc.MaxValueBytes)
	cfg := testBootstrapConfig(t, map[string]string{"HITCH_STORE_RESTORE_BACKUP_DIR": source})
	credentials := offlineRestoreCredentials(t)
	runtime.GC()
	done, samples := make(chan struct{}), make(chan restoreSample, 1)
	go sampleRestore(cfg.DataDir, done, samples)
	start := time.Now()
	instance, err := OpenContext(t.Context(), cfg, credentials)
	close(done)
	sample := <-samples
	if err != nil {
		t.Fatal(err)
	}
	if err := instance.Close(); err != nil {
		t.Fatal(err)
	}
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	rss := uint64(usage.Maxrss)
	if runtime.GOOS != "darwin" {
		rss *= 1024
	}
	t.Logf("cut_bytes=%d sampled_heap_bytes=%d peak_rss_bytes=%d sampled_store_bytes=%d sampled_pending_bytes=%d pending_generations=%d elapsed=%s",
		payload, sample.heap, rss, sample.disk, sample.pending, sample.generations, time.Since(start).Round(time.Millisecond))
	if sample.heap > 96<<20 || sample.generations != 1 || sample.pending == 0 {
		t.Fatalf("restore exceeded the 96 MiB sampled heap budget or did not observe a single staging generation: %+v", sample)
	}
}

type restoreSample struct {
	heap, disk, pending uint64
	generations         int
}

func sampleRestore(dir string, done <-chan struct{}, result chan<- restoreSample) {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	var peak restoreSample
	for {
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		peak.heap = max(peak.heap, mem.HeapAlloc)
		var disk, pending uint64
		pendingDirs := make(map[string]uint64)
		_ = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return nil // Transient files can disappear while sampling.
			}
			if entry.IsDir() && strings.HasPrefix(entry.Name(), "state-restore-") {
				active, _ := os.ReadFile(filepath.Join(filepath.Dir(path), "CURRENT"))
				if string(active) != entry.Name() {
					pendingDirs[path] = 0
				}
			}
			if !entry.IsDir() {
				if info, err := entry.Info(); err == nil {
					disk += uint64(info.Size())
					for generation := range pendingDirs {
						if strings.HasPrefix(path, generation+string(os.PathSeparator)) {
							pendingDirs[generation] += uint64(info.Size())
							break
						}
					}
				}
			}
			return nil
		})
		generations := 0
		for generation, size := range pendingDirs {
			active, _ := os.ReadFile(filepath.Join(filepath.Dir(generation), "CURRENT"))
			if string(active) != filepath.Base(generation) {
				generations++
				pending += size
			}
		}
		peak.disk = max(peak.disk, disk)
		peak.pending = max(peak.pending, pending)
		peak.generations = max(peak.generations, generations)
		select {
		case <-done:
			result <- peak
			return
		case <-ticker.C:
		}
	}
}

func writeOnlineCut(t *testing.T, dir string, records, valueBytes int) uint64 {
	t.Helper()
	manifest := backup.Manifest{
		Format: 6, CutID: "test-cut", CreatedAt: time.Unix(1, 0).UTC(),
		Timestamp: 2, Incarnation: []byte("format-6-source!"), BackupID: []byte("format-6-backup!"),
	}
	artifact := func(name string, size uint64, digest [32]byte) backup.Artifact {
		return backup.Artifact{File: name, Bytes: size, SHA256: digest}
	}
	logical := sha256.New()
	value := make([]byte, valueBytes)
	var total uint64
	for i := uint32(1); i <= 3; i++ {
		ks := fmt.Sprintf("ks%d", i)
		name := fmt.Sprintf("shard-%d.bin", i+1)
		file, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		imageDigest, perShard := sha256.New(), sha256.New()
		buffer := bufio.NewWriterSize(io.MultiWriter(file, imageDigest), 64<<10)
		logicalRecords := io.MultiWriter(logical, perShard)
		const magic = "hitch-logical-shard\x07"
		_, _ = buffer.WriteString(magic)
		size := uint64(len(magic))
		for j := range records {
			address := binary.BigEndian.AppendUint32(mvcc.PhysicalPosition(ks, []byte{0, 0xff}), uint32(j))
			keyField := binary.BigEndian.AppendUint32(nil, uint32(len(address)))
			keyField = append(keyField, address...)
			valueField := binary.BigEndian.AppendUint32(nil, uint32(len(value)))
			_, _ = logicalRecords.Write(keyField)
			_, _ = logicalRecords.Write(valueField)
			_, _ = logicalRecords.Write(value)
			row := append([]byte{'i'}, keyField...)
			row = binary.BigEndian.AppendUint64(row, 1)
			row = append(row, valueField...)
			_, _ = buffer.Write(row)
			_, _ = buffer.Write(value)
			size += uint64(len(row) + len(value))
		}
		if err := errors.Join(buffer.Flush(), file.Close()); err != nil {
			t.Fatal(err)
		}
		bounds := new(cluster.PhysicalKeyRange)
		if i > 1 {
			bounds.Start = mvcc.PhysicalPosition(ks, nil)
		}
		if i < 3 {
			bounds.End = mvcc.PhysicalPosition(fmt.Sprintf("ks%d", i+1), nil)
		}
		manifest.Shards = append(manifest.Shards, backup.Shard{
			Route: &cluster.ShardRoute{
				Range: bounds,
				Target: &cluster.ShardTarget{
					ShardId: uint64(i + 1), RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: manifest.Incarnation,
				},
			},
			Image: artifact(name, size, [32]byte(imageDigest.Sum(nil))),
			ImageDigest: mvcc.ImageDigest{
				Records: uint64(records), LogicalHash: [32]byte(perShard.Sum(nil)), DecisionHash: sha256.Sum256(nil),
			},
		})
		total += size
	}
	manifest.LogicalHash = [32]byte(logical.Sum(nil))
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteRestoreFile(t, filepath.Join(dir, "manifest.json"), data)
	return total + uint64(len(data))
}

func openAndCloseRestore(t *testing.T, cfg config.Config, credentials *identity.Credentials) {
	t.Helper()
	instance, err := OpenContext(t.Context(), cfg, credentials)
	if err != nil {
		t.Fatal(err)
	}
	if err := instance.Close(); err != nil {
		t.Fatal(err)
	}
}

func changeFixtureTimestamp(t *testing.T, path string) (original, modified []byte) {
	t.Helper()
	original = mustReadBootstrapFile(t, path)
	modified = bytes.Clone(original)
	const timestampOffset = len("hitch-logical-shard\x07") + 1 + 4 + 10
	binary.BigEndian.PutUint64(modified[timestampOffset:], 2)
	return original, modified
}

func mustWriteRestoreFile(t *testing.T, path string, body []byte) {
	t.Helper()
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
}

func offlineRestoreCredentials(t *testing.T) *identity.Credentials {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		Subject: pkix.Name{CommonName: "restore test CA"},
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, public, private)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		URIs: []*url.URL{{Scheme: "hitch", Host: "store", Path: "/1"}},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca, public, private)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath, keyPath, caPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"), filepath.Join(dir, "ca.pem")
	mustWriteRestoreFile(t, certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	mustWriteRestoreFile(t, keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}))
	mustWriteRestoreFile(t, caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))
	credentials, err := identity.Load(identity.Files{CertFile: certPath, KeyFile: keyPath, CAFile: caPath}, identity.Store(1))
	if err != nil {
		t.Fatal(err)
	}
	return credentials
}
