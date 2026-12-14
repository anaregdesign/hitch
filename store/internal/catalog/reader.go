package catalog

import (
	"bytes"
	"math"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	MaxSnapshotTTLMillis uint64 = 60_000
	maxReaderPins               = 256
	readerOpen                  = "open-reader"
	readerClose                 = "close-reader"
)

// Readers and operator backups share a GC minimum, never a token namespace,
// a renewal API or a quota. Once created the entire pin is immutable.
type readerPin struct {
	Owner string                 `json:"owner"`
	Lease *cluster.SnapshotLease `json:"lease"`
	TTL   uint64                 `json:"ttl_ms"`
}

func (b *backupState) validateReaders(incarnation []byte, highWater uint64) error {
	if len(b.Readers) > maxReaderPins {
		return ErrInvalid
	}
	for i, p := range b.Readers {
		l := p.Lease
		if len(l.GetSnapshotId()) != 16 || len(p.Owner) == 0 || len(p.Owner) > 128 ||
			!mvcc.ValidKeyspace(l.Keyspace) || l.ReadTs == 0 || l.ReadTs > highWater ||
			p.TTL == 0 || p.TTL > MaxSnapshotTTLMillis || l.ExpiresUnixMs <= p.TTL ||
			len(incarnation) == 0 || !bytes.Equal(incarnation, l.ClusterIncarnation) ||
			i > 0 && bytes.Compare(b.Readers[i-1].Lease.SnapshotId, l.SnapshotId) >= 0 {
			return ErrInvalid
		}
	}
	return nil
}

func (b *backupState) readerIndex(id []byte) (int, bool) {
	return slices.BinarySearchFunc(b.Readers, id, func(p readerPin, id []byte) int { return bytes.Compare(p.Lease.SnapshotId, id) })
}

func (b *backupState) changeReader(input backupCommandInput, highWater uint64) (proto.Message, uint64, error) {
	now := input.NowUnixMs
	if len(input.Owner) == 0 || len(input.Owner) > 128 || now == 0 {
		return nil, highWater, ErrInvalid
	}
	if input.Kind == readerClose {
		l := input.ReaderLease
		if !bytes.Equal(input.ClusterIncarnation, l.GetClusterIncarnation()) || len(l.GetSnapshotId()) != 16 || l.GetReadTs() == 0 {
			return nil, highWater, ErrInvalid
		}
		if i, ok := b.readerIndex(l.SnapshotId); ok {
			if b.Readers[i].Owner != input.Owner || !proto.Equal(b.Readers[i].Lease, l) {
				return nil, highWater, ErrUnauthorized
			}
			b.Readers = slices.Delete(b.Readers, i, i+1)
		}
		return &cluster.CloseSnapshotResponse{}, highWater, nil
	}
	req := input.ReaderRequest
	if !bytes.Equal(input.ClusterIncarnation, req.GetClusterIncarnation()) || len(req.GetSnapshotId()) != 16 || !mvcc.ValidKeyspace(req.GetKeyspace()) ||
		req.TtlMs == 0 || req.TtlMs > MaxSnapshotTTLMillis || now > math.MaxUint64-req.TtlMs {
		return nil, highWater, ErrInvalid
	}
	i, found := b.readerIndex(req.SnapshotId)
	if !found {
		if len(b.Readers) >= maxReaderPins {
			return nil, highWater, ErrBusy
		}
		if highWater >= math.MaxUint64-1 {
			return nil, highWater, ErrExhausted
		}
		highWater++
		l := &cluster.SnapshotLease{ClusterIncarnation: bytes.Clone(input.ClusterIncarnation), SnapshotId: bytes.Clone(req.SnapshotId), Keyspace: req.Keyspace, ReadTs: highWater, ExpiresUnixMs: now + req.TtlMs}
		b.Readers = slices.Insert(b.Readers, i, readerPin{Owner: input.Owner, Lease: l, TTL: req.TtlMs})
	}
	pin := b.Readers[i]
	if pin.Owner != input.Owner || pin.Lease.Keyspace != req.Keyspace || pin.TTL != req.TtlMs {
		return nil, highWater, ErrUnauthorized
	}
	if now < pin.Lease.ExpiresUnixMs-pin.TTL {
		return nil, highWater, ErrStale
	}
	return &cluster.OpenSnapshotResponse{Lease: pin.Lease, RemainingMs: pin.Lease.ExpiresUnixMs - now}, highWater, nil
}

func OpenSnapshotCommand(req *cluster.OpenSnapshotRequest, owner string, now uint64) ([]byte, error) {
	return makeBackupCommand(backupCommandInput{Kind: readerOpen, ClusterIncarnation: req.GetClusterIncarnation(), NowUnixMs: now, Owner: owner, ReaderRequest: req})
}

func CloseSnapshotCommand(lease *cluster.SnapshotLease, owner string, now uint64) ([]byte, error) {
	return makeBackupCommand(backupCommandInput{Kind: readerClose, ClusterIncarnation: lease.GetClusterIncarnation(), NowUnixMs: now, Owner: owner, ReaderLease: lease})
}

func DecodeOpenSnapshot(raw []byte) (*cluster.OpenSnapshotResponse, error) {
	return decodeTopologyOutcome(raw, new(cluster.OpenSnapshotResponse))
}

func DecodeCloseSnapshot(raw []byte) (*cluster.CloseSnapshotResponse, error) {
	return decodeTopologyOutcome(raw, new(cluster.CloseSnapshotResponse))
}

// SnapshotRemaining requires a Catalog quorum barrier. Reject a clock earlier
// than issuance. Neither retries nor reads refresh the fixed deadline.
func (c *Machine) SnapshotRemaining(owner string, lease *cluster.SnapshotLease, now uint64) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil || c.topology.backup == nil || !bytes.Equal(c.topology.incarnation, lease.GetClusterIncarnation()) {
		return 0
	}
	b := c.topology.backup
	if i, ok := b.readerIndex(lease.GetSnapshotId()); ok {
		r := b.Readers[i]
		if r.Owner == owner && proto.Equal(r.Lease, lease) && now >= r.Lease.ExpiresUnixMs-r.TTL && now < r.Lease.ExpiresUnixMs {
			return r.Lease.ExpiresUnixMs - now
		}
	}
	return 0
}
