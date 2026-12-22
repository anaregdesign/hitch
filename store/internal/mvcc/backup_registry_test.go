package mvcc

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestTopicRegistryCut(t *testing.T) {
	ctx := t.Context()
	p, err := messaging.Parse("[]")
	requireNoError(t, err)
	src := openTestMachine(t, t.TempDir())
	requireNoError(t, src.ConfigureMessaging(p))
	q := &cluster.ChangeTopicRequest{Incarnation: bytes.Repeat([]byte{1}, 16), Keyspace: "shop", TopicId: "events", OperationId: "create",
		Definition: append([]byte(`{"keyspace":"shop","id":"events","partitions":257,"publishers":["app"],"groups":{"audit":["r"]},"retention_bytes":4194304,"retain_until_ack":true}`), bytes.Repeat([]byte{' '}, registryBlock)...)}
	r, err := new(messaging.Registry).Begin(p, q)
	requireNoError(t, err)
	r = r.Finish(true)
	retired := &cluster.ChangeTopicRequest{Incarnation: q.Incarnation, Keyspace: "shop", TopicId: "old", OperationId: "old", Definition: bytes.Replace(q.Definition, []byte("events"), []byte("old"), 1)}
	r, err = r.Begin(p, retired)
	requireNoError(t, err)
	r = r.Finish(true)
	retired.Delete, retired.ExpectedRevision, retired.OperationId, retired.Definition = true, 1, "delete", nil
	r, err = r.Begin(p, retired)
	requireNoError(t, err)
	r = r.Finish(true)
	data, err := json.Marshal(r)
	requireNoError(t, err)
	requireNoError(t, src.db.Put(TopicRegistryKey, data))
	requireNoError(t, src.Messaging().Install(r))
	req := messageCut(t, src, 12)
	export, err := src.OpenBackupExport(req)
	requireNoError(t, err)
	defer export.Close()
	var image bytes.Buffer
	image.WriteString(BackupShardMagic)
	first := 0
	complete, err := export.Export(ctx, 1024, func(batch *cluster.BackupRecordBatch) error {
		for _, rec := range batch.Records {
			if len(rec.Value) > registryBlock {
				t.Fatal("unbounded registry record")
			}
			requireNoError(t, WriteBackupEntry(&image, rec))
			if first == 0 {
				first = image.Len()
			}
		}
		return nil
	})
	requireNoError(t, err)
	if complete.RecordCount < 2 {
		t.Fatal("missing registry page")
	}
	route := src.Route()
	route.Target.ClusterIncarnation = bytes.Repeat([]byte{7}, 16)
	var cut RegistryCut
	d, err := cut.Digest(ctx, bytes.NewReader(image.Bytes()), route.Range, 12, nil)
	requireNoError(t, err)
	if !bytes.Equal(d.LogicalHash[:], complete.RangeSha256) || cut.Registry.Serial != 3 {
		t.Fatal("incomplete registry")
	}
	if _, err := cut.Digest(ctx, bytes.NewReader([]byte(BackupShardMagic)), route.Range, 12, nil); err == nil {
		t.Fatal("admitted divergent shard")
	}
	if _, err := BackupDigest(ctx, bytes.NewReader(image.Bytes()[:first]), route.Range, 12, nil); err == nil {
		t.Fatal("admitted truncation")
	}
	dir := t.TempDir()
	dest, err := Open(dir, route.Target, route.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer dest.Close()
	stage := func() (*PreparedRestore, error) {
		return dest.PrepareBackup(ctx, bytes.NewReader(image.Bytes()), route, 12, sha256.Sum256(image.Bytes()), d)
	}
	if _, err := stage(); err == nil {
		t.Fatal("accepted missing bootstrap policy")
	}
	requireNoError(t, dest.ConfigureMessaging(p))
	staged, err := stage()
	requireNoError(t, err)
	defer staged.Close()
	requireNoError(t, staged.Publish())
	requireNoError(t, dest.Close())
	reopened, err := Open(dir, route.Target, route.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	defer reopened.Close()
	requireNoError(t, reopened.ConfigureMessaging(p))
	policy := reopened.Messaging()
	ack, done, err := policy.Registry().Completed(q)
	requireNoError(t, err)
	if !done || !ack.Accepted || policy.Topic("shop", "events").Partitions != 257 || policy.Topic("shop", "old") != nil {
		t.Fatal("lost receipt, layout or tombstone")
	}
	_, rev, err := policy.Registry().Current(policy, "shop", "old")
	requireNoError(t, err)
	if rev != 2 || bytes.Equal(src.Target().ClusterIncarnation, reopened.Target().ClusterIncarnation) {
		t.Fatal("restore did not fence previous identity")
	}
}
