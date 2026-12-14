package mvcc

import (
	"bytes"
	"context"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const maxReadIntentTxns = 8

func collectReadIntents(ctx context.Context, snapshot keyGetter, request proto.Message) error {
	var overlaps []ReadIntent
	var size int
	add := func(key []byte, intent *intentRecord) error {
		if bytes.Equal(key, intent.txn.PrimaryKey) {
			return ErrReadIntentOverlap
		}
		for i := range overlaps {
			if proto.Equal(overlaps[i].Transaction, intent.txn) {
				if len(overlaps[i].Keys) == MaxOperations || size+len(key) > MaxPublicBytes {
					return ErrReadIntentOverlap
				}
				overlaps[i].Keys = append(overlaps[i].Keys, bytes.Clone(key))
				size += len(key)
				return nil
			}
		}
		size += len(key) + proto.Size(intent.txn)
		if len(overlaps) == maxReadIntentTxns || size > MaxPublicBytes {
			return ErrReadIntentOverlap
		}
		overlaps = append(overlaps, ReadIntent{intent.txn, [][]byte{bytes.Clone(key)}})
		return nil
	}
	point := func(keyspace string, key []byte) error {
		intent, err := loadIntent(ctx, snapshot, keyspace, key)
		if intent == nil || err != nil {
			return err
		}
		return add(key, intent)
	}
	switch request := request.(type) {
	case *cluster.GetRequest:
		input := request.GetRequest()
		if err := point(input.GetKeyspace(), input.GetKey()); err != nil {
			return err
		}
	case *cluster.BatchGetRequest:
		input := request.GetRequest()
		seen := make(map[string]struct{}, len(input.GetKeys()))
		for _, key := range input.GetKeys() {
			if _, ok := seen[string(key)]; ok {
				continue
			}
			seen[string(key)] = struct{}{}
			if err := point(input.GetKeyspace(), key); err != nil {
				return err
			}
		}
	case *cluster.ApplyRequest:
		input := request.GetRequest()
		seen := make(map[string]struct{}, len(input.GetChecks())+len(input.GetMutations()))
		for _, check := range input.GetChecks() {
			key := check.GetKey()
			if _, ok := seen[string(key)]; ok {
				continue
			}
			seen[string(key)] = struct{}{}
			if err := point(input.GetKeyspace(), key); err != nil {
				return err
			}
		}
		for _, mutation := range input.GetMutations() {
			key := mutation.GetKey()
			if _, ok := seen[string(key)]; ok {
				continue
			}
			seen[string(key)] = struct{}{}
			if err := point(input.GetKeyspace(), key); err != nil {
				return err
			}
		}
	case *cluster.ScanRequest:
		// Range reads require a fenced base.
		base, ok := snapshot.(*tarp.Snapshot)
		if !ok {
			return ErrInvalid
		}
		lower, upper := scanKeyRange(intentFamily, request)
		for entry, err := range base.ScanRange(ctx, lower, upper) {
			if err != nil {
				return err
			}
			if len(entry.Key) < 4 {
				return errCorrupt
			}
			ks, key, ok := SplitPhysicalPosition(entry.Key[1:])
			if !ok || len(key) == 0 || ks != request.Keyspace {
				return errCorrupt
			}
			intent, err := decodeIntent(entry.Value, request.Keyspace, key)
			if err != nil {
				return err
			}
			if err := add(key, intent); err != nil {
				return err
			}
		}
	default:
		return ErrInvalid
	}
	if len(overlaps) != 0 {
		return &ReadIntentOverlap{overlaps}
	}
	return nil
}

func (m *Machine) CheckResolution(request *cluster.ResolveLocksRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return tarp.ErrClosed
	}
	return m.checkResolution(request)
}

// AlreadyResolved checks applied markers against a previously authenticated
// outcome for this exact transaction. Markers alone do not bind its full identity.
func (m *Machine) AlreadyResolved(ctx context.Context, request *cluster.ResolveLocksRequest, commit uint64) (bool, error) {
	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return false, tarp.ErrClosed
	}
	if err := m.checkResolution(request); err != nil {
		m.mu.Unlock()
		return false, err
	}
	snapshot, err := m.appliedView()
	m.mu.Unlock()
	if err != nil {
		return false, err
	}
	defer snapshot.base.Close()
	snapshot.projectResolutions(request.Entries)
	entry := request.Entries[0]
	return alreadyResolved(ctx, snapshot, entry.Transaction, entry.Keys, commit)
}

// An intent deletion must shadow the pinned base together with its
// decision marker. Resolution never needs to inspect version history.
func (v *batchOverlayView) projectResolutions(entries []*cluster.ResolveLocksEntry) {
	if len(v.pending) == 0 {
		return
	}
	for _, entry := range entries {
		txn := entry.Transaction
		for _, key := range entry.Keys {
			v.projectRecord(decidedKey(txn, key))
			v.projectRecord(addressKey(intentFamily, txn.Keyspace, key))
		}
	}
	v.pending = nil
}

func alreadyResolved(ctx context.Context, snapshot keyGetter, txn *cluster.TxnRef, keys [][]byte, commit uint64) (bool, error) {
	for _, key := range keys {
		raw, err := lookup(ctx, snapshot, decidedKey(txn, key))
		if err != nil || raw == nil {
			return false, err
		}
		decision, err := decodeKeyDecision(raw)
		if err != nil || decision.commit != commit {
			return false, err
		}
		hold, err := loadIntent(ctx, snapshot, txn.Keyspace, key)
		if err != nil || hold != nil && proto.Equal(hold.txn, txn) {
			return false, err
		}
	}
	return true, nil
}
