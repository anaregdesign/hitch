package backup

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	legacyFormatVersion = 1
	MaxMigrationSplits  = 32
	stagingDirName      = ".staging"
)

// KeyspaceMapping maps one Format-1 uint32 keyspace_id to one canonical
// Format-2 string Keyspace name.
type KeyspaceMapping struct {
	SourceID       uint32
	TargetKeyspace string
}

// MigrateOptions configures an offline Format-1 -> Format-2 backup migration.
type MigrateOptions struct {
	SourceDir       string
	DestDir         string
	Mappings        []KeyspaceMapping
	DecimalFallback bool
	Splits          [][]byte
	SplitsExplicit  bool
}

// ParseMapping parses a single "<uint32>=<keyspace>" entry.
func ParseMapping(spec string) (KeyspaceMapping, error) {
	lhs, rhs, ok := strings.Cut(spec, "=")
	if !ok || lhs == "" || rhs == "" {
		return KeyspaceMapping{}, fmt.Errorf("invalid keyspace mapping %q: expected <uint32>=<keyspace>", spec)
	}
	parsed, err := strconv.ParseUint(lhs, 10, 32)
	if err != nil || parsed == 0 || strconv.FormatUint(parsed, 10) != lhs {
		return KeyspaceMapping{}, fmt.Errorf("invalid source keyspace_id %q: expected canonical nonzero uint32", lhs)
	}
	if !mvcc.ValidKeyspace(rhs) {
		return KeyspaceMapping{}, fmt.Errorf("invalid target Keyspace %q", rhs)
	}
	return KeyspaceMapping{SourceID: uint32(parsed), TargetKeyspace: rhs}, nil
}

// ParseMappings parses a comma-separated HITCH_MIGRATE_KEYSPACE_MAP list and
// rejects duplicate source IDs or duplicate explicit target Keyspace names.
func ParseMappings(value string) ([]KeyspaceMapping, error) {
	items := strings.Split(value, ",")
	out := make([]KeyspaceMapping, 0, len(items))
	seenSource := make(map[uint32]string, len(items))
	seenTarget := make(map[string]uint32, len(items))
	for _, item := range items {
		m, err := ParseMapping(item)
		if err != nil {
			return nil, err
		}
		if prev, dup := seenSource[m.SourceID]; dup {
			return nil, fmt.Errorf("duplicate mapping for source keyspace_id %d (%q and %q)", m.SourceID, prev, m.TargetKeyspace)
		}
		if prevID, dup := seenTarget[m.TargetKeyspace]; dup {
			return nil, fmt.Errorf("duplicate target Keyspace %q (from %d and %d)", m.TargetKeyspace, prevID, m.SourceID)
		}
		seenSource[m.SourceID] = m.TargetKeyspace
		seenTarget[m.TargetKeyspace] = m.SourceID
		out = append(out, m)
	}
	return out, nil
}

func resolveKeyspaceMappings(explicit []KeyspaceMapping, decimalFallback bool, neededIDs map[uint32]struct{}) (map[uint32]string, error) {
	bySource := make(map[uint32]string, len(explicit))
	checkedSet := make(map[uint32]struct{}, len(explicit)+len(neededIDs))
	for _, m := range explicit {
		if m.SourceID == 0 {
			return nil, errors.New("keyspace_id 0 cannot be mapped")
		}
		if !mvcc.ValidKeyspace(m.TargetKeyspace) {
			return nil, fmt.Errorf("invalid target Keyspace %q", m.TargetKeyspace)
		}
		if prev, dup := bySource[m.SourceID]; dup {
			return nil, fmt.Errorf("duplicate mapping for source keyspace_id %d (%q and %q)", m.SourceID, prev, m.TargetKeyspace)
		}
		bySource[m.SourceID] = m.TargetKeyspace
		checkedSet[m.SourceID] = struct{}{}
	}
	for id := range neededIDs {
		if id == 0 {
			return nil, errors.New("Format-1 backup references reserved keyspace_id 0")
		}
		checkedSet[id] = struct{}{}
	}

	resolved := make(map[uint32]string, len(checkedSet))
	byTarget := make(map[string]uint32, len(checkedSet))
	for _, id := range slices.Sorted(maps.Keys(checkedSet)) {
		name, ok := bySource[id]
		if !ok {
			if !decimalFallback {
				return nil, fmt.Errorf("Format-1 backup references unmapped keyspace_id %d", id)
			}
			name = strconv.FormatUint(uint64(id), 10)
			if !mvcc.ValidKeyspace(name) {
				return nil, fmt.Errorf("decimal fallback for keyspace_id %d produced invalid Keyspace %q", id, name)
			}
		}
		if prevID, exists := byTarget[name]; exists && prevID != id {
			return nil, fmt.Errorf("target Keyspace collision on %q between source keyspace_id %d and %d", name, prevID, id)
		}
		byTarget[name] = id
		resolved[id] = name
	}
	return resolved, nil
}

func pathsOverlap(a, b string) bool {
	ca, cb := filepath.Clean(a), filepath.Clean(b)
	if ca == cb {
		return true
	}
	relAB, errAB := filepath.Rel(ca, cb)
	if errAB == nil && relAB != ".." && !strings.HasPrefix(relAB, ".."+string(filepath.Separator)) {
		return true
	}
	relBA, errBA := filepath.Rel(cb, ca)
	if errBA == nil && relBA != ".." && !strings.HasPrefix(relBA, ".."+string(filepath.Separator)) {
		return true
	}
	return false
}

// Migrate verifies a stopped Format-1 (v0.4.0) cluster backup cut in
// opts.SourceDir before emitting output, resolves and checks all source
// keyspace_ids across records, settled decisions, and shard boundaries, stages
// translated entries in bounded Tarp storage (16 MiB index & 16 MiB value cache
// budgets), repartitions in global physical key order across target splits, and
// verifies all Format-2 images and digests before publishing manifest.json.
func Migrate(ctx context.Context, opts MigrateOptions) (_ *Manifest, err error) {
	if strings.TrimSpace(opts.SourceDir) == "" || strings.TrimSpace(opts.DestDir) == "" {
		return nil, errors.New("migration source and destination directories are required")
	}
	if pathsOverlap(opts.SourceDir, opts.DestDir) {
		return nil, errors.New("migration source and destination directories must not overlap")
	}
	if _, statErr := os.Lstat(opts.DestDir); statErr == nil {
		return nil, fmt.Errorf("migration destination %q already exists", opts.DestDir)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, statErr
	}

	// Validate explicit mappings and explicit target splits up front before reading.
	if _, err := resolveKeyspaceMappings(opts.Mappings, opts.DecimalFallback, nil); err != nil {
		return nil, err
	}
	if opts.SplitsExplicit {
		if len(opts.Splits) == 0 || len(opts.Splits) > MaxMigrationSplits {
			return nil, fmt.Errorf("HITCH_MIGRATE_SPLITS must specify between 1 and %d split boundaries", MaxMigrationSplits)
		}
		prev := mvcc.MinPhysicalPosition
		for _, split := range opts.Splits {
			if !mvcc.ValidPhysicalPosition(split) || bytes.Compare(split, prev) <= 0 {
				return nil, errors.New("HITCH_MIGRATE_SPLITS boundaries must increase strictly above MinPhysicalPosition")
			}
			prev = split
		}
	}

	// Pass 1: Verify Format-1 manifest, Catalog, shard SHA-256s, digests,
	// timestamps, and contiguous range coverage while collecting needed IDs,
	// without creating opts.DestDir or buffering records in memory.
	var src Manifest
	if err := readJSON(filepath.Join(opts.SourceDir, manifestName), &src); err != nil {
		return nil, err
	}
	if src.Format != legacyFormatVersion || len(src.Incarnation) != 16 || src.CreatedAt.IsZero() ||
		src.Timestamp >= math.MaxUint64-1 || !validCutID(src.CutID) || len(src.Shards) == 0 {
		return nil, errors.New("unsupported or incomplete Format-1 cluster backup manifest")
	}

	var rawCatalog []byte
	if err := readArtifact(ctx, opts.SourceDir, src.Catalog, catalogName, func(r io.Reader) error {
		var readErr error
		rawCatalog, readErr = io.ReadAll(r)
		return readErr
	}); err != nil {
		return nil, err
	}
	legacyCatalog, err := catalog.InspectFormat1Snapshot(src.Catalog.Index, src.Timestamp, src.Incarnation, rawCatalog)
	if err != nil {
		return nil, err
	}
	if len(legacyCatalog.Routes) != len(src.Shards) {
		return nil, errors.New("Format-1 catalog route count disagrees with manifest shards")
	}

	ids := make(map[uint64]bool, len(src.Shards))
	neededIDs := make(map[uint32]struct{})
	var sourceBounds [][]byte
	legacyLogical := sha256.New()
	var prior []byte

	for i, shard := range src.Shards {
		target, bounds := shard.Route.GetTarget(), shard.Route.GetRange()
		id := target.GetShardId()
		if id <= 1 || ids[id] || target.RangeEpoch == 0 || target.MembershipVersion == 0 ||
			!bytes.Equal(target.ClusterIncarnation, src.Incarnation) || bounds == nil || !bytes.Equal(prior, bounds.Start) ||
			(bounds.Start != nil && (!mvcc.ValidLegacyPhysicalPosition(bounds.Start) || bytes.Compare(bounds.Start, mvcc.LegacyMinPhysicalPosition) <= 0)) ||
			(i < len(src.Shards)-1 && (!mvcc.ValidLegacyPhysicalPosition(bounds.End) || bytes.Compare(bounds.Start, bounds.End) >= 0)) ||
			(i == len(src.Shards)-1 && bounds.End != nil) {
			return nil, errors.New("Format-1 backup manifest contains incomplete or overlapping shard ranges")
		}
		catRoute := proto.CloneOf(legacyCatalog.Routes[i])
		catRoute.LeaderReplicaId = 0
		manifestRoute := proto.CloneOf(shard.Route)
		manifestRoute.LeaderReplicaId = 0
		if !proto.Equal(catRoute.GetTarget(), manifestRoute.GetTarget()) ||
			!proto.Equal(catRoute.GetRange(), manifestRoute.GetRange()) {
			return nil, errors.New("Format-1 catalog shard route disagrees with manifest")
		}
		ids[id], prior = true, bounds.End

		if len(bounds.Start) > 0 {
			neededIDs[binary.BigEndian.Uint32(bounds.Start[:4])] = struct{}{}
			sourceBounds = append(sourceBounds, bounds.Start)
		}
		if len(bounds.End) > 0 {
			neededIDs[binary.BigEndian.Uint32(bounds.End[:4])] = struct{}{}
			sourceBounds = append(sourceBounds, bounds.End)
		}

		if err := readArtifact(ctx, opts.SourceDir, shard.Image, shardFile(id), func(r io.Reader) error {
			digest, shardErr := mvcc.InspectFormat1Shard(ctx, r, bounds.Start, bounds.End, src.Timestamp, legacyLogical, neededIDs)
			if shardErr != nil {
				return shardErr
			}
			if digest != shard.ImageDigest {
				return fmt.Errorf("Format-1 shard %d logical content does not match the manifest", id)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if !bytes.Equal(src.LogicalHash[:], legacyLogical.Sum(nil)) {
		return nil, errors.New("Format-1 cluster logical content does not match the manifest")
	}

	resolved, err := resolveKeyspaceMappings(opts.Mappings, opts.DecimalFallback, neededIDs)
	if err != nil {
		return nil, err
	}

	var splits [][]byte
	if opts.SplitsExplicit {
		splits = opts.Splits
	} else {
		candidates := make([][]byte, 0, len(sourceBounds))
		for _, bound := range sourceBounds {
			ksID := binary.BigEndian.Uint32(bound[:4])
			mappedKS, ok := resolved[ksID]
			if !ok {
				return nil, fmt.Errorf("Format-1 shard boundary references unmapped keyspace_id %d", ksID)
			}
			cand := mvcc.PhysicalPosition(mappedKS, bound[4:])
			if bytes.Compare(cand, mvcc.MinPhysicalPosition) > 0 {
				candidates = append(candidates, cand)
			}
		}
		slices.SortFunc(candidates, bytes.Compare)
		splits = slices.CompactFunc(candidates, bytes.Equal)
		if len(splits) > MaxMigrationSplits {
			return nil, fmt.Errorf("translated Format-2 shard boundaries (%d) exceed maximum of %d splits; specify HITCH_MIGRATE_SPLITS", len(splits), MaxMigrationSplits)
		}
	}

	newCatalogBytes, routes, err := catalog.BuildFormat2Snapshot(legacyCatalog, splits)
	if err != nil {
		return nil, err
	}

	// Pass 2: Stage translated visible records and settled primary decisions in
	// bounded Tarp storage, iterate in global physical key order across routes,
	// remove temporary staging, and self-verify before publishing manifest.json.
	if err := os.Mkdir(opts.DestDir, 0o700); err != nil {
		return nil, fmt.Errorf("create fresh migrated backup destination: %w", err)
	}
	defer func() {
		if _, statErr := os.Lstat(filepath.Join(opts.DestDir, manifestName)); err != nil && errors.Is(statErr, os.ErrNotExist) {
			err = errors.Join(err, os.RemoveAll(opts.DestDir))
		}
	}()
	if err := syncDirectory(filepath.Dir(opts.DestDir)); err != nil {
		return nil, err
	}

	stager, err := mvcc.OpenMigrationStager(filepath.Join(opts.DestDir, stagingDirName))
	if err != nil {
		return nil, err
	}
	defer func() {
		err = errors.Join(err, stager.Cleanup())
	}()

	for _, shard := range src.Shards {
		id := shard.Route.GetTarget().GetShardId()
		bounds := shard.Route.GetRange()
		if err := readArtifact(ctx, opts.SourceDir, shard.Image, shardFile(id), func(r io.Reader) error {
			digest, shardErr := stager.StageFormat1Shard(ctx, r, bounds.Start, bounds.End, src.Timestamp, resolved)
			if shardErr != nil {
				return shardErr
			}
			if digest != shard.ImageDigest {
				return fmt.Errorf("Format-1 shard %d changed during migration staging", id)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if err := stager.Seal(); err != nil {
		return nil, err
	}

	catalogCut := Artifact{
		Index:  src.Catalog.Index,
		Term:   src.Catalog.Term,
		Voters: slices.Clone(src.Catalog.Voters),
		File:   catalogName,
		Bytes:  uint64(len(newCatalogBytes)),
		SHA256: sha256.Sum256(newCatalogBytes),
	}
	if err := checkpoint.CheckSpace(opts.DestDir, catalogCut.Bytes); err != nil {
		return nil, err
	}
	if err := writeAtomic(filepath.Join(opts.DestDir, catalogName), newCatalogBytes); err != nil {
		return nil, err
	}

	outManifest := &Manifest{
		Format:      formatVersion,
		CutID:       src.CutID,
		Incarnation: bytes.Clone(src.Incarnation),
		Timestamp:   src.Timestamp,
		Catalog:     catalogCut,
		CreatedAt:   src.CreatedAt,
	}

	var maxShardIndex, maxShardTerm uint64
	for _, s := range src.Shards {
		maxShardIndex = max(maxShardIndex, s.Image.Index)
		maxShardTerm = max(maxShardTerm, s.Image.Term)
	}

	clusterLogical := sha256.New()
	verifyLogical := sha256.New()
	var emittedRecords, emittedDecisions uint64
	for _, route := range routes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		voters := make([]uint64, 0, len(route.Replicas))
		for _, rep := range route.Replicas {
			voters = append(voters, rep.ReplicaId)
		}
		slices.Sort(voters)
		fileName := shardFile(route.Target.ShardId)
		imgBytes, imgSHA, imgDigest, err := writeMigratedShardFile(
			ctx, opts.DestDir, fileName, route.Range, src.Timestamp, stager, clusterLogical,
		)
		if err != nil {
			return nil, err
		}
		emittedRecords += imgDigest.Records
		emittedDecisions += imgDigest.Decisions
		shardCut := Shard{
			Route: route,
			Image: Artifact{
				Index:  maxShardIndex,
				Term:   maxShardTerm,
				Voters: voters,
				File:   fileName,
				Bytes:  imgBytes,
				SHA256: imgSHA,
			},
			ImageDigest: imgDigest,
		}
		if err := verifyShard(ctx, opts.DestDir, shardCut, outManifest.Timestamp, verifyLogical); err != nil {
			return nil, err
		}
		outManifest.Shards = append(outManifest.Shards, shardCut)
	}

	stagedRecords, stagedDecisions := stager.StagedCounts()
	if emittedRecords != stagedRecords || emittedDecisions != stagedDecisions {
		return nil, errors.New("migrated shard partition record or decision count disagrees with staged input")
	}
	if err := stager.Cleanup(); err != nil {
		return nil, err
	}

	copy(outManifest.LogicalHash[:], clusterLogical.Sum(nil))
	if !bytes.Equal(outManifest.LogicalHash[:], verifyLogical.Sum(nil)) {
		return nil, errors.New("migrated cluster logical hash verification failed")
	}

	body, err := json.MarshalIndent(outManifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if len(body) >= maxMetadataBytes {
		return nil, errors.New("migrated backup manifest exceeds its metadata size limit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := checkpoint.CheckSpace(opts.DestDir, uint64(len(body))+1); err != nil {
		return nil, err
	}
	if err := syncDirectory(opts.DestDir); err != nil {
		return nil, err
	}
	if err := writeAtomic(filepath.Join(opts.DestDir, manifestName), append(body, '\n')); err != nil {
		return nil, err
	}
	if _, err := Load(ctx, opts.DestDir); err != nil {
		return nil, fmt.Errorf("self-verify migrated Format-2 backup cut: %w", err)
	}
	return outManifest, nil
}

func writeMigratedShardFile(
	ctx context.Context,
	destination, fileName string,
	bounds *cluster.PhysicalKeyRange,
	floor uint64,
	stager *mvcc.MigrationStager,
	clusterLogical hash.Hash,
) (size uint64, digest [32]byte, imgDigest mvcc.ImageDigest, err error) {
	file, err := os.OpenFile(filepath.Join(destination, fileName), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, digest, imgDigest, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()

	sum := sha256.New()
	var counter byteCounter
	buf := bufio.NewWriterSize(io.MultiWriter(file, sum, &counter), 64<<10)
	imgDigest, err = stager.WriteShard(ctx, buf, bounds, floor, clusterLogical)
	if err != nil {
		return 0, digest, imgDigest, err
	}
	if err := buf.Flush(); err != nil {
		return 0, digest, imgDigest, err
	}
	if err := file.Sync(); err != nil {
		return 0, digest, imgDigest, err
	}
	return uint64(counter), [32]byte(sum.Sum(nil)), imgDigest, nil
}
