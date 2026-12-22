package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"strings"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

// A replicated Registry applies even to shards with no Topic rows. It is
// outside the user range. Emit it after public records, before Topic rows.
const registryFamily byte = 'j'
const registryBlock = 256 << 10

func (p *BackupExportPin) visitRegistry(ctx context.Context, visit func(*cluster.BackupRecord) error) error {
	raw, err := lookup(ctx, p.snapshot, TopicRegistryKey)
	if err != nil || len(raw) == 0 {
		return err
	}
	fingerprint := p.policy.Fingerprint()
	if len(fingerprint) != sha256.Size {
		return errCorrupt
	}
	payload := append(fingerprint, raw...)
	if _, err := decodeRegistry(payload); err != nil {
		return err
	}
	for i := 0; i < len(payload); i += registryBlock {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec := &cluster.BackupRecord{PrivateFamily: uint32(registryFamily), Keyspace: "hitch", LogicalKey: binary.BigEndian.AppendUint32(nil, uint32(i)), CommitTs: 1, Value: payload[i:min(i+registryBlock, len(payload))]}
		if err := visit(rec); err != nil {
			return err
		}
	}
	return nil
}

func decodeRegistry(payload []byte) (*messaging.Registry, error) {
	if len(payload) <= sha256.Size || len(payload) > messaging.MaxRegistryBytes+sha256.Size {
		return nil, errCorrupt
	}
	raw := payload[sha256.Size:]
	var r messaging.Registry
	if json.Unmarshal(raw, &r) != nil || r.Pending != nil || r.Decision != "" || r.Serial == 0 || uint64(len(r.Receipts)) != r.Serial {
		return nil, errCorrupt
	}
	again, err := json.Marshal(&r)
	if err != nil || !bytes.Equal(again, raw) {
		return nil, errCorrupt
	}
	validName := func(key string, n int) bool {
		parts := strings.Split(key, "\x00")
		if len(parts) != n {
			return false
		}
		for _, name := range parts {
			if !ValidKeyspace(name) {
				return false
			}
		}
		return true
	}
	for k, rec := range r.Receipts {
		if !validName(k, 3) || len(rec.Digest) != sha256.Size {
			return nil, errCorrupt
		}
	}
	for k, e := range r.Entries {
		if !validName(k, 2) || e.Revision == 0 || e.Revision-1 > r.Serial {
			return nil, errCorrupt
		}
	}
	if new(messaging.Policy).Install(&r) != nil {
		return nil, errCorrupt
	}
	return &r, nil
}

// RegistryCut checks every independently exported shard against the same
// committed log. A missing copy after a change also invalidates the cut.
type RegistryCut struct {
	seen        bool
	fingerprint []byte
	Registry    *messaging.Registry
}

func (c *RegistryCut) Digest(ctx context.Context, input io.Reader, bounds *cluster.PhysicalKeyRange, floor uint64, clusterRecords hash.Hash) (ImageDigest, error) {
	var raw []byte
	var reg *messaging.Registry
	d, err := walkBackup(ctx, input, bounds, floor, clusterRecords, func(payload []byte, r *messaging.Registry) error {
		raw, reg = payload, r
		return nil
	}, nil, nil)
	if err != nil {
		return d, err
	}
	var fingerprint []byte
	if raw != nil {
		fingerprint = messaging.Digest(raw)
	}
	if c.seen && !bytes.Equal(c.fingerprint, fingerprint) {
		return d, errors.New("inconsistent Topic registry in cluster backup")
	}
	c.seen, c.fingerprint, c.Registry = true, fingerprint, reg
	return d, nil
}
