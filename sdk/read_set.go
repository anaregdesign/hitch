package sdk

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/sdk/internal/kv"
	"google.golang.org/protobuf/proto"
)

const maxReadSetKeyBytes = 16 << 10

// ErrReadSetConflict indicates that the same logical key was observed twice in
// a single ReadSet with different presence or revision state.
var ErrReadSetConflict = errors.New("conflicting ReadSet observation for key")

type readSetObservation struct {
	key      []byte
	present  bool
	revision []byte
	view     []byte
	point    bool
}

// ReadSet collects point-key and range observations and lowers them into
// hitch.kv.v1.Check preconditions for single-shard 1PC or cross-shard 2PC Apply,
// preventing write skew on observed keys without issuing synthetic writes.
type ReadSet struct {
	index   map[string]int
	entries []readSetObservation
}

// NewReadSet creates an empty ReadSet.
func NewReadSet() *ReadSet {
	return &ReadSet{index: make(map[string]int)}
}

// Len returns the number of distinct keys recorded in the ReadSet.
func (rs *ReadSet) Len() int {
	if rs == nil {
		return 0
	}
	return len(rs.entries)
}

// Observe records a point-key read observation. Passing a nil record observes
// key absence (EXISTENCE_ABSENT); passing a non-nil record observes its exact
// committed Revision. Observing the same key again with the same state is
// idempotent; observing a different presence or revision returns an error
// matching ErrReadSetConflict.
func (rs *ReadSet) Observe(key []byte, record *pb.Record) error {
	if rs == nil {
		return invalidRequest("a non-nil ReadSet is required")
	}
	if len(key) == 0 || len(key) > maxReadSetKeyBytes {
		return invalidRequest("ReadSet key must be 1..16384 bytes")
	}
	var present bool
	var revision []byte
	if record != nil {
		if len(record.Key) != 0 && !bytes.Equal(record.Key, key) {
			return invalidRequest("ReadSet record key does not match observed key")
		}
		if len(record.Revision) == 0 {
			return invalidRequest("ReadSet present record requires a non-empty revision")
		}
		present = true
		revision = record.Revision
	}
	if rs.index == nil {
		rs.index = make(map[string]int)
	}
	if idx, exists := rs.index[string(key)]; exists {
		prev := rs.entries[idx]
		if !prev.point {
			rs.entries[idx].point = true
			rs.entries[idx].present = present
			rs.entries[idx].revision = bytes.Clone(revision)
			return nil
		}
		if prev.present != present || !bytes.Equal(prev.revision, revision) {
			return publicError(connect.NewError(connect.CodeInvalidArgument, ErrReadSetConflict))
		}
		return nil
	}
	rs.index[string(key)] = len(rs.entries)
	rs.entries = append(rs.entries, readSetObservation{
		key:      bytes.Clone(key),
		present:  present,
		point:    true,
		revision: bytes.Clone(revision),
	})
	return nil
}

// ObserveAbsent records that key was absent when read.
func (rs *ReadSet) ObserveAbsent(key []byte) error {
	return rs.Observe(key, nil)
}

// ObserveGet records the observation returned by Keyspace.Get for key.
func (rs *ReadSet) ObserveGet(key []byte, response *pb.GetResponse) error {
	if response == nil {
		return invalidRequest("GetResponse is required")
	}
	return rs.Observe(key, response.GetRecord())
}

// ObserveBatchGetResults records observations returned by Keyspace.BatchGetKeys
// or BatchGetResponse.Results aligned 1:1 with keys.
func (rs *ReadSet) ObserveBatchGetResults(keys [][]byte, results []*pb.BatchGetResult) error {
	if rs == nil {
		return invalidRequest("a non-nil ReadSet is required")
	}
	if len(keys) != len(results) {
		return invalidRequest("ReadSet keys and BatchGet results must have identical length")
	}
	for i, key := range keys {
		if err := rs.Observe(key, results[i].GetRecord()); err != nil {
			return err
		}
	}
	return nil
}

// ObserveBatchGet records observations returned by Keyspace.BatchGet for keys.
func (rs *ReadSet) ObserveBatchGet(keys [][]byte, response *pb.BatchGetResponse) error {
	if response == nil {
		return invalidRequest("BatchGetResponse is required")
	}
	return rs.ObserveBatchGetResults(keys, response.GetResults())
}

// Checks returns freshly cloned hitch.kv.v1.Check preconditions in the exact
// order distinct keys were observed.
func (rs *ReadSet) Checks() []*pb.Check {
	if rs == nil || len(rs.entries) == 0 {
		return nil
	}
	checks := make([]*pb.Check, len(rs.entries))
	for i, entry := range rs.entries {
		k := bytes.Clone(entry.key)
		if !entry.point {
			checks[i] = &pb.Check{Key: k}
		} else if entry.present {
			checks[i] = CheckRevision(k, bytes.Clone(entry.revision))
		} else {
			checks[i] = CheckAbsent(k)
		}
		checks[i].ReadView = bytes.Clone(entry.view)
	}
	return checks
}

// ApplyRequest builds an ApplyRequest combining the ReadSet's lowered Check
// preconditions with mutations.
func (rs *ReadSet) ApplyRequest(mutations ...*pb.Mutation) *pb.ApplyRequest {
	return &pb.ApplyRequest{
		Checks:    rs.Checks(),
		Mutations: mutations,
	}
}

// ObserveRange collects a complete bounded scan. The caller must use
// rs.ApplyRequest to validate observations before relying on the result.
// A change elsewhere in a covered shard may conservatively abort the Apply.
// A failed scan leaves rs unchanged.
func (rs *ReadSet) ObserveRange(ctx context.Context, space *Keyspace, bounds *pb.KeyRange) ([]*pb.Record, error) {
	if rs == nil || space == nil || space.client == nil {
		return nil, invalidRequest("ReadSet and Keyspace are required")
	}
	ctx, cancel := context.WithTimeout(ctx, space.client.operationTimeout)
	defer cancel()
	rows, guards, err := space.client.coordinator.GuardedScan(ctx, space.name, bounds)
	if err != nil {
		return nil, publicError(err)
	}
	if err := rs.addViews(guards); err != nil {
		return nil, err
	}
	return rows, nil
}

func (rs *ReadSet) addViews(guards []*pb.Check) error {
	next := ReadSet{entries: slices.Clone(rs.entries), index: maps.Clone(rs.index)}
	if next.index == nil {
		next.index = make(map[string]int)
	}
	for _, g := range guards {
		i, ok := next.index[string(g.Key)]
		if !ok {
			i = len(next.entries)
			next.index[string(g.Key)] = i
			next.entries = append(next.entries, readSetObservation{key: bytes.Clone(g.Key)})
		}
		entry := &next.entries[i]
		if len(entry.view) > 0 && !bytes.Equal(entry.view, g.ReadView) {
			return ErrReadSetConflict
		}
		entry.view = bytes.Clone(g.ReadView)
	}
	if next.Len() > 128 || proto.Size(next.ApplyRequest()) > kv.MaxMessageBytes {
		return publicError(connect.NewError(connect.CodeResourceExhausted, errors.New("ReadSet exceeds Apply budget")))
	}
	*rs = next
	return nil
}
