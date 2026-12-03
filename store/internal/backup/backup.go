package backup

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

// Capture requires one matching stopped majority for metadata and every active
// shard. Manifest publication completes the artifact only after all image files
// have been written durably.
func Capture(ctx context.Context, directories []string, destination, cutID string) (_ *Manifest, err error) {
	stores, err := openSources(ctx, directories, cutID)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, closeSources(stores)) }()
	catalogCut, placement, err := captureCatalog(ctx, stores)
	if err != nil {
		return nil, err
	}
	if err := os.Mkdir(destination, 0o700); err != nil {
		return nil, fmt.Errorf("create fresh backup destination: %w", err)
	}
	defer func() {
		if _, statErr := os.Lstat(filepath.Join(destination, manifestName)); err != nil && errors.Is(statErr, os.ErrNotExist) {
			err = errors.Join(err, os.RemoveAll(destination))
		}
	}()
	if err := syncDirectory(filepath.Dir(destination)); err != nil {
		return nil, err
	}
	manifest := &Manifest{
		Format: formatVersion, CutID: cutID, Incarnation: placement.Incarnation,
		Timestamp: placement.Timestamp, Catalog: catalogCut, CreatedAt: time.Now().UTC(),
	}
	if err := checkpoint.CheckSpace(destination, catalogCut.Bytes); err != nil {
		return nil, err
	}
	if err := writeAtomic(filepath.Join(destination, catalogName), placement.Snapshot); err != nil {
		return nil, err
	}
	placement.Snapshot = nil
	logical := sha256.New()
	for _, route := range placement.Routes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cut, sourceDir, err := captureShard(ctx, stores, route, placement.Timestamp)
		if err != nil {
			return nil, fmt.Errorf("capture shard %d: %w", route.Target.ShardId, err)
		}
		if err := writeShard(ctx, destination, sourceDir, cut, placement.Timestamp); err != nil {
			return nil, fmt.Errorf("write shard %d: %w", route.Target.ShardId, err)
		}
		if err := verifyShard(ctx, destination, cut, placement.Timestamp, logical); err != nil {
			return nil, err
		}
		manifest.Shards = append(manifest.Shards, cut)
	}
	copy(manifest.LogicalHash[:], logical.Sum(nil))
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if len(body) >= maxMetadataBytes {
		return nil, errors.New("backup manifest exceeds its metadata size limit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := checkpoint.CheckSpace(destination, uint64(len(body))+1); err != nil {
		return nil, err
	}
	if err := syncDirectory(destination); err != nil {
		return nil, err
	}
	if err := writeAtomic(filepath.Join(destination, manifestName), append(body, '\n')); err != nil {
		return nil, err
	}
	return manifest, nil
}

func captureCatalog(ctx context.Context, stores map[uint64]source) (Artifact, catalog.BackupState, error) {
	var candidates []Artifact
	var failures error
	for _, store := range stores {
		if !store.seal.Catalog {
			continue
		}
		state, err := catalog.ReadBackup(ctx, filepath.Join(store.dir, "catalog"))
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		position, err := consensus.InspectCut(ctx, filepath.Join(store.dir, "raft-1"), store.seal.StoreID)
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		if position.Index != state.Index || len(position.Conf.Voters) != 3 ||
			!bytes.Equal(state.Incarnation, store.seal.Incarnation) {
			failures = errors.Join(failures, errors.New("catalog Raft and state-machine positions differ at the backup cut"))
			continue
		}
		current := artifact(catalogName, position, uint64(len(state.Snapshot)), sha256.Sum256(state.Snapshot))
		if slices.ContainsFunc(candidates, func(other Artifact) bool { return matches(current, other) }) {
			return current, state, nil
		}
		candidates = append(candidates, current)
	}
	return Artifact{}, catalog.BackupState{}, errors.Join(errors.New("no matching stopped catalog quorum"), failures)
}

func captureShard(ctx context.Context, stores map[uint64]source, route *cluster.ShardRoute, timestamp uint64) (Shard, string, error) {
	var candidates []Artifact
	var failures error
	var voters []uint64
	for _, replica := range route.Replicas {
		if replica.GetLearner() {
			return Shard{}, "", errors.New("backup cannot capture a pending learner")
		}
		voters = append(voters, replica.ReplicaId)
	}
	slices.Sort(voters)
	for _, replica := range route.Replicas {
		if err := ctx.Err(); err != nil {
			return Shard{}, "", err
		}
		store := stores[replica.GetStore().GetStoreId()]
		index := slices.IndexFunc(store.seal.Replicas, func(local LocalReplica) bool {
			return local.ShardID == route.Target.ShardId && local.ReplicaID == replica.ReplicaId
		})
		if index < 0 {
			continue
		}
		local := store.seal.Replicas[index]
		position, err := consensus.InspectCut(ctx, filepath.Join(store.dir, "raft-"+local.Name), local.ReplicaID)
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		sourceDir := filepath.Join(store.dir, "state-"+local.Name)
		sum := sha256.New()
		var count byteCounter
		app, err := mvcc.WriteBackup(ctx, sourceDir, route, io.MultiWriter(sum, &count))
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		current := artifact(shardFile(route.Target.ShardId), position, uint64(count), [32]byte(sum.Sum(nil)))
		if position.Index != app.Index || app.MaxTimestamp > timestamp || !slices.Equal(current.Voters, voters) {
			failures = errors.Join(failures, errors.New("shard backup cut has mismatched applied indexes, voters, or timestamp high-water marks"))
			continue
		}
		candidates = append(candidates, current)
		matching := 0
		for _, other := range candidates {
			if matches(current, other) {
				matching++
			}
		}
		if matching > len(voters)/2 {
			return Shard{Route: route, Image: current, ImageDigest: app.ImageDigest}, sourceDir, nil
		}
	}
	return Shard{}, "", errors.Join(errors.New("no matching stopped shard quorum"), failures)
}

type byteCounter uint64

func (c *byteCounter) Write(p []byte) (int, error) {
	*c += byteCounter(len(p))
	return len(p), nil
}

func writeShard(ctx context.Context, destination, sourceDir string, shard Shard, timestamp uint64) (err error) {
	if err := checkpoint.CheckSpace(destination, shard.Image.Bytes); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(destination, shard.Image.File), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	sink := &shardWriter{file: file, remaining: shard.Image.Bytes}
	buffer := bufio.NewWriterSize(sink, 64<<10)
	state, err := mvcc.WriteBackup(ctx, sourceDir, shard.Route, buffer)
	if err != nil {
		return err
	}
	if state.Index != shard.Image.Index || state.MaxTimestamp > timestamp || state.ImageDigest != shard.ImageDigest {
		return errors.New("stopped shard changed between quorum inspection and capture")
	}
	if err := buffer.Flush(); err != nil {
		return err
	}
	return file.Sync()
}

type shardWriter struct {
	file      *os.File
	remaining uint64
}

func (w *shardWriter) Write(p []byte) (int, error) {
	if uint64(len(p)) > w.remaining {
		return 0, errors.New("stopped shard grew between quorum inspection and capture")
	}
	n, err := w.file.Write(p)
	w.remaining -= uint64(n)
	return n, err
}

func artifact(name string, position consensus.CutPosition, size uint64, digest [32]byte) Artifact {
	voters := slices.Clone(position.Conf.Voters)
	slices.Sort(voters)
	return Artifact{Index: position.Index, Term: position.Term, Voters: voters, File: name, Bytes: size, SHA256: digest}
}

func matches(a, b Artifact) bool {
	return a.Index == b.Index && a.Term == b.Term && a.Bytes == b.Bytes && a.SHA256 == b.SHA256 && slices.Equal(a.Voters, b.Voters)
}

func shardFile(id uint64) string { return fmt.Sprintf("shard-%d.bin", id) }

type Verified struct {
	Manifest  Manifest
	directory string
}

// Load streams the entire cut to verify format, checksums and complete range
// coverage before touching any new Store. Only the manifest stays in memory.
func Load(ctx context.Context, directory string) (*Verified, error) {
	verified := &Verified{directory: directory}
	m := &verified.Manifest
	if err := readJSON(filepath.Join(directory, manifestName), m); err != nil {
		return nil, err
	}
	if m.Format != formatVersion || len(m.Incarnation) != 16 || m.CreatedAt.IsZero() ||
		m.Timestamp >= math.MaxUint64-1 || !validCutID(m.CutID) || len(m.Shards) == 0 {
		return nil, errors.New("unsupported or incomplete cluster backup manifest")
	}
	if err := readArtifact(ctx, directory, m.Catalog, catalogName, nil); err != nil {
		return nil, err
	}
	ids := make(map[uint64]bool, len(m.Shards))
	logical := sha256.New()
	var prior []byte
	for i, shard := range m.Shards {
		target, bounds := shard.Route.GetTarget(), shard.Route.GetRange()
		id := target.GetShardId()
		if id <= 1 || ids[id] || target.RangeEpoch == 0 || target.MembershipVersion == 0 ||
			!bytes.Equal(target.ClusterIncarnation, m.Incarnation) || bounds == nil || !bytes.Equal(prior, bounds.Start) ||
			(bounds.Start != nil && !mvcc.ValidPhysicalPosition(bounds.Start)) ||
			(i < len(m.Shards)-1 && (!mvcc.ValidPhysicalPosition(bounds.End) || bytes.Compare(bounds.Start, bounds.End) >= 0)) ||
			(i == len(m.Shards)-1 && bounds.End != nil) {
			return nil, errors.New("backup manifest contains incomplete or overlapping shard ranges")
		}
		ids[id], prior = true, bounds.End
		if err := verifyShard(ctx, directory, shard, m.Timestamp, logical); err != nil {
			return nil, err
		}
	}
	if !bytes.Equal(m.LogicalHash[:], logical.Sum(nil)) {
		return nil, errors.New("cluster logical content does not match the manifest")
	}
	return verified, nil
}

func verifyShard(ctx context.Context, dir string, shard Shard, floor uint64, logical hash.Hash) error {
	id := shard.Route.GetTarget().GetShardId()
	return readArtifact(ctx, dir, shard.Image, shardFile(id), func(reader io.Reader) error {
		digest, err := mvcc.BackupDigest(ctx, reader, shard.Route.Range, floor, logical)
		if err != nil || digest != shard.ImageDigest {
			return errors.Join(fmt.Errorf("shard %d logical content does not match the manifest", id), err)
		}
		return nil
	})
}

// RestoreShard verifies the image again while building the generation; the
// previously verified cut is not assumed to be unchanged on disk.
func (v *Verified) RestoreShard(ctx context.Context, index int, m *mvcc.Machine, route *cluster.ShardRoute) (err error) {
	shard := v.Manifest.Shards[index]
	if !proto.Equal(route.GetRange(), shard.Route.Range) {
		return errors.New("restore route does not match the backup shard range")
	}
	var staged *mvcc.PreparedRestore
	defer func() {
		if staged != nil {
			err = errors.Join(err, staged.Close())
		}
	}()
	err = readArtifact(ctx, v.directory, shard.Image, shardFile(shard.Route.Target.ShardId), func(reader io.Reader) error {
		var err error
		staged, err = m.PrepareBackup(ctx, reader, route, v.Manifest.Timestamp, shard.Image.SHA256, shard.ImageDigest)
		return err
	})
	if err != nil {
		return err
	}
	return staged.Publish()
}

func readArtifact(ctx context.Context, directory string, artifact Artifact, expectedName string, consume func(io.Reader) error) (err error) {
	if artifact.File != expectedName || artifact.Index == 0 || artifact.Term == 0 || artifact.Bytes == 0 ||
		artifact.Bytes >= math.MaxInt64 || len(artifact.Voters) != 3 {
		return errors.New("invalid backup image metadata")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	path := filepath.Join(directory, expectedName)
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || uint64(info.Size()) != artifact.Bytes {
		return fmt.Errorf("backup image %s has unexpected size or file type", expectedName)
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	opened, err := file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, opened) || uint64(opened.Size()) != artifact.Bytes {
		return fmt.Errorf("backup image %s changed before verification", expectedName)
	}
	sum := sha256.New()
	input := &io.LimitedReader{R: cutReader{ctx: ctx, Reader: file}, N: int64(artifact.Bytes) + 1}
	reader := io.TeeReader(input, sum)
	if consume != nil {
		if err := consume(reader); err != nil {
			return err
		}
	}
	// Catalog and already-imported images still require a complete byte digest.
	if _, err := io.Copy(io.Discard, reader); err != nil {
		return err
	}
	if input.N != 1 || [32]byte(sum.Sum(nil)) != artifact.SHA256 {
		return fmt.Errorf("backup image %s does not match its manifest", expectedName)
	}
	return ctx.Err()
}

type cutReader struct {
	ctx context.Context
	io.Reader
}

func (r cutReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}
