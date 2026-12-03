package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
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
	if err := syncDirectory(filepath.Dir(destination)); err != nil {
		return nil, err
	}
	manifest := &Manifest{
		Format: formatVersion, CutID: cutID, Incarnation: placement.Incarnation,
		Timestamp: placement.Timestamp, Catalog: catalogCut, CreatedAt: time.Now().UTC(),
	}
	if err := writeAtomic(filepath.Join(destination, catalogName), placement.Snapshot); err != nil {
		return nil, err
	}
	logical := sha256.New()
	for _, route := range placement.Routes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cut, payload, err := captureShard(ctx, stores, route, placement.Timestamp)
		if err != nil {
			return nil, fmt.Errorf("capture shard %d: %w", route.Target.ShardId, err)
		}
		if err := writeAtomic(filepath.Join(destination, cut.Image.File), payload); err != nil {
			return nil, err
		}
		digest, err := mvcc.BackupDigest(payload, route.Range, placement.Timestamp, logical)
		if err != nil || digest != cut.ImageDigest {
			return nil, errors.Join(fmt.Errorf("shard %d logical content does not match the cut", route.Target.ShardId), err)
		}
		manifest.Shards = append(manifest.Shards, cut)
	}
	copy(manifest.LogicalHash[:], logical.Sum(nil))
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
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
		current := artifact(catalogName, position, state.Snapshot)
		if slices.ContainsFunc(candidates, func(other Artifact) bool { return matches(current, other) }) {
			return current, state, nil
		}
		candidates = append(candidates, current)
	}
	return Artifact{}, catalog.BackupState{}, errors.Join(errors.New("no matching stopped catalog quorum"), failures)
}

func captureShard(ctx context.Context, stores map[uint64]source, route *cluster.ShardRoute, timestamp uint64) (Shard, []byte, error) {
	var candidates []Artifact
	var failures error
	var voters []uint64
	for _, replica := range route.Replicas {
		if replica.GetLearner() {
			return Shard{}, nil, errors.New("backup cannot capture a pending learner")
		}
		voters = append(voters, replica.ReplicaId)
	}
	slices.Sort(voters)
	for _, replica := range route.Replicas {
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
		app, err := mvcc.ReadBackup(ctx, filepath.Join(store.dir, "state-"+local.Name), route)
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		current := artifact(shardFile(route.Target.ShardId), position, app.Image)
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
			return Shard{Route: route, Image: current, ImageDigest: app.ImageDigest}, app.Image, nil
		}
	}
	return Shard{}, nil, errors.Join(errors.New("no matching stopped shard quorum"), failures)
}

func artifact(name string, position consensus.CutPosition, data []byte) Artifact {
	voters := slices.Clone(position.Conf.Voters)
	slices.Sort(voters)
	return Artifact{Index: position.Index, Term: position.Term, Voters: voters, File: name, Bytes: uint64(len(data)), SHA256: sha256.Sum256(data)}
}

func matches(a, b Artifact) bool {
	return a.Index == b.Index && a.Term == b.Term && a.SHA256 == b.SHA256 && slices.Equal(a.Voters, b.Voters)
}

func shardFile(id uint64) string { return fmt.Sprintf("shard-%d.bin", id) }

type Verified struct {
	Manifest Manifest
	Images   [][]byte
}

// Load checks format, checksums and complete range coverage before restore
// touches any new Store. Images follow the active range order in the manifest.
func Load(directory string) (*Verified, error) {
	return load(directory, true)
}

// LoadManifest validates the complete cut without retaining its images.
func LoadManifest(directory string) (Manifest, error) {
	cut, err := load(directory, false)
	if err != nil {
		return Manifest{}, err
	}
	return cut.Manifest, nil
}

func load(directory string, keepImages bool) (*Verified, error) {
	verified := new(Verified)
	m := &verified.Manifest
	if err := readJSON(filepath.Join(directory, manifestName), m); err != nil {
		return nil, err
	}
	if m.Format != formatVersion || len(m.Incarnation) != 16 || m.CreatedAt.IsZero() ||
		m.Timestamp >= math.MaxUint64-1 || !validCutID(m.CutID) || len(m.Shards) == 0 {
		return nil, errors.New("unsupported or incomplete cluster backup manifest")
	}
	if _, err := verifiedFile(directory, m.Catalog, catalogName); err != nil {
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
		payload, err := verifiedFile(directory, shard.Image, shardFile(id))
		if err != nil {
			return nil, err
		}
		digest, err := mvcc.BackupDigest(payload, bounds, m.Timestamp, logical)
		if err != nil || digest != shard.ImageDigest {
			return nil, errors.Join(fmt.Errorf("shard %d logical content does not match the manifest", id), err)
		}
		if keepImages {
			verified.Images = append(verified.Images, payload)
		}
	}
	if !bytes.Equal(m.LogicalHash[:], logical.Sum(nil)) {
		return nil, errors.New("cluster logical content does not match the manifest")
	}
	return verified, nil
}

func verifiedFile(directory string, artifact Artifact, expectedName string) ([]byte, error) {
	if artifact.File != expectedName || artifact.Index == 0 || artifact.Term == 0 || artifact.Bytes == 0 ||
		len(artifact.Voters) != 3 {
		return nil, errors.New("invalid backup image metadata")
	}
	path := filepath.Join(directory, expectedName)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || uint64(info.Size()) != artifact.Bytes {
		return nil, fmt.Errorf("backup image %s has unexpected size or file type", expectedName)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if uint64(len(data)) != artifact.Bytes || sha256.Sum256(data) != artifact.SHA256 {
		return nil, fmt.Errorf("backup image %s does not match its manifest", expectedName)
	}
	return data, nil
}
