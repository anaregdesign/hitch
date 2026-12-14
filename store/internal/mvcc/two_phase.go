package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"slices"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

type keyOperation struct {
	check    *cluster.IndexedCheck
	mutation *kv.Mutation
}

func prewriteOperations(request *cluster.PrewriteRequest) map[string]keyOperation {
	set := request.GetWriteSet()
	result := make(map[string]keyOperation, len(set.GetChecks())+len(set.GetMutations()))
	for _, check := range set.GetChecks() {
		result[string(check.GetCheck().GetKey())] = keyOperation{check: check}
	}
	for _, mutation := range set.GetMutations() {
		key := string(mutation.GetKey())
		op := result[key]
		op.mutation = mutation
		result[key] = op
	}
	return result
}

func validatePrewrite(request *cluster.PrewriteRequest) error {
	if err := validateTxn(request.GetTarget(), request.GetTransaction()); err != nil {
		return err
	}
	set := request.GetWriteSet()
	count := len(set.GetChecks()) + len(set.GetMutations())
	if count == 0 {
		return ErrInvalid
	}
	if count > MaxOperations {
		return ErrTooLarge
	}
	checks := make(map[string]bool)
	indexes := make(map[uint32]bool)
	for _, item := range set.Checks {
		index := item.GetRequestIndex()
		key := string(item.GetCheck().GetKey())
		if index >= MaxOperations || indexes[index] || checks[key] || !validCheck(item.GetCheck()) {
			return ErrInvalid
		}
		checks[key], indexes[index] = true, true
	}
	mutations := make(map[string]bool)
	for _, mutation := range set.Mutations {
		key := string(mutation.GetKey())
		if mutations[key] || !validMutation(mutation) || mutation.GetPublishOnly() != nil {
			return ErrInvalid
		}
		mutations[key] = true
	}
	primaryKey := string(request.Transaction.PrimaryKey)
	if (request.Primary != nil) != (checks[primaryKey] || mutations[primaryKey]) {
		return ErrInvalid
	}
	if prewriteKind(request) == combinedPrewrite {
		if err := validateCombined(request); err != nil {
			return err
		}
	}
	if request.Primary == nil {
		return nil
	}
	manifest := make(map[string]bool)
	if len(request.Primary.ParticipantKeys) > MaxOperations {
		return ErrTooLarge
	}
	for _, key := range request.Primary.ParticipantKeys {
		if !validLogicalKey(key) || manifest[string(key)] {
			return ErrInvalid
		}
		manifest[string(key)] = true
	}
	for key := range checks {
		if !manifest[key] {
			return ErrInvalid
		}
	}
	for key := range mutations {
		if !manifest[key] {
			return ErrInvalid
		}
	}
	return nil
}

func (m *Machine) applyPrewrite(batch *tarp.WriteBatch, next *state, request *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	return m.applyPrewriteWithView(batch, next, snapshotReader{snapshot}, request)
}

// BlockingIntentGroup summarizes conflicting intents held by another
// transaction on keys touched by a Prewrite request.
type BlockingIntentGroup struct {
	Transaction *cluster.TxnRef
	Keys        [][]byte
	Secondary   bool
}

// PrewritePrecheck reports active conflicting intents discovered on the local
// MVCC snapshot when no monotonic Snapshot Isolation conflict already rejects
// the transaction.
type PrewritePrecheck struct {
	Blocking []BlockingIntentGroup
}

// CheckPrewriteLocal inspects the local applied MVCC snapshot before proposing
// Prewrite to Raft. It returns ErrTxnConflict only when committed/durable MVCC
// state already proves an irreversible conflict for request.Transaction.
func (m *Machine) CheckPrewriteLocal(ctx context.Context, request *cluster.PrewriteRequest) (PrewritePrecheck, error) {
	if err := validatePrewrite(request); err != nil {
		return PrewritePrecheck{}, err
	}
	txn := request.Transaction
	ops := prewriteOperations(request)
	keys := slices.Sorted(maps.Keys(ops))

	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return PrewritePrecheck{}, tarp.ErrClosed
	}
	if m.checkActiveTarget(request.Target) != nil {
		m.mu.Unlock()
		return PrewritePrecheck{}, nil
	}
	for _, key := range keys {
		if m.owns(txn.Keyspace, []byte(key)) != nil {
			m.mu.Unlock()
			return PrewritePrecheck{}, nil
		}
	}
	phaseFloor := m.state.phaseFloor
	reader, err := m.appliedView()
	m.mu.Unlock()
	if err != nil {
		return PrewritePrecheck{}, err
	}
	defer reader.base.Close()

	if len(reader.pending) > 0 {
		if request.Primary != nil {
			reader.projectRecord(primaryKey(txn))
		}
		for _, key := range keys {
			reader.projectPoint(txn.Keyspace, []byte(key), true)
			reader.projectRecord(decidedKey(txn, []byte(key)))
		}
		reader.pending = nil
	}
	var existing *primaryRecord
	if request.Primary != nil {
		manifest := proto.CloneOf(request.Primary)
		slices.SortFunc(manifest.ParticipantKeys, bytes.Compare)
		existing, err = loadPrimary(ctx, reader, txn)
		if err != nil {
			return PrewritePrecheck{}, err
		}
		if existing != nil && request.Primary.Combined != nil {
			// Replay and rollback races are resolved by the ordered command.
			return PrewritePrecheck{}, nil
		}
		if existing != nil && (existing.mode != twoPhaseMode || existing.status.GetRolledBack() != nil ||
			!proto.Equal(existing.manifest, manifest)) {
			return PrewritePrecheck{}, ErrTxnConflict
		}
	}

	type txnGroupKey struct {
		keyspace string
		startTs  uint64
		primary  string
	}
	var blocking []BlockingIntentGroup
	groupIdx := make(map[txnGroupKey]int)

	for _, key := range keys {
		op := ops[key]
		keyBytes := []byte(key)
		hash, err := prewriteHash(request, op)
		if err != nil {
			return PrewritePrecheck{}, err
		}
		hold, err := loadIntent(ctx, reader, txn.Keyspace, keyBytes)
		if err != nil {
			return PrewritePrecheck{}, err
		}
		if hold != nil {
			if proto.Equal(hold.txn, txn) {
				if hold.hash != hash {
					return PrewritePrecheck{}, ErrTxnConflict
				}
				continue
			}
			latest, err := reader.latestVersion(ctx, txn.Keyspace, keyBytes, math.MaxUint64)
			if err != nil {
				return PrewritePrecheck{}, err
			}
			if latest.timestamp > txn.StartTs || txn.StartTs <= phaseFloor {
				return PrewritePrecheck{}, ErrTxnConflict
			}
			gk := txnGroupKey{
				keyspace: hold.txn.Keyspace,
				startTs:  hold.txn.StartTs,
				primary:  string(hold.txn.PrimaryKey),
			}
			if idx, ok := groupIdx[gk]; ok {
				blocking[idx].Keys = append(blocking[idx].Keys, bytes.Clone(keyBytes))
				if bytes.Equal(keyBytes, hold.txn.PrimaryKey) {
					blocking[idx].Secondary = false
				}
			} else {
				groupIdx[gk] = len(blocking)
				blocking = append(blocking, BlockingIntentGroup{
					Transaction: hold.txn,
					Keys:        [][]byte{bytes.Clone(keyBytes)},
					Secondary:   !bytes.Equal(keyBytes, hold.txn.PrimaryKey),
				})
			}
			continue
		}
		decidedMinimum, err := decidedIntent(reader, txn, keyBytes, hash)
		if err != nil {
			return PrewritePrecheck{}, err
		}
		if decidedMinimum != 0 {
			continue
		}
		if txn.StartTs <= phaseFloor || (existing != nil && existing.status.GetCommitted() != nil) {
			return PrewritePrecheck{}, ErrTxnConflict
		}
		if _, err := checkCurrent(ctx, reader, txn, keyBytes); err != nil {
			return PrewritePrecheck{}, err
		}
	}
	return PrewritePrecheck{Blocking: blocking}, nil
}

func (m *Machine) applyPrewriteWithView(batch txnWrites, next *state, snapshot mvccReader, request *cluster.PrewriteRequest) (*cluster.PrewriteResponse, error) {
	if err := validatePrewrite(request); err != nil {
		return nil, err
	}
	if err := m.checkActiveTarget(request.Target); err != nil {
		return nil, err
	}
	txn := request.Transaction
	ops := prewriteOperations(request)
	keys := slices.Sorted(maps.Keys(ops))
	for _, key := range keys {
		if err := m.owns(txn.Keyspace, []byte(key)); err != nil {
			return nil, err
		}
	}
	baseIntents, baseOutbox := next.intents, next.outbox
	var messageWork int
	ctx := context.Background()
	var existing *primaryRecord
	var manifest *cluster.PrimaryPrewrite
	var err error
	if request.Primary != nil {
		manifest = proto.CloneOf(request.Primary)
		slices.SortFunc(manifest.ParticipantKeys, bytes.Compare)
		existing, err = loadPrimary(ctx, snapshot, txn)
		if err != nil {
			return nil, err
		}
		if request.Primary.Combined != nil {
			return m.applyCombined(batch, next, snapshot, request, existing)
		}
		if existing != nil && (existing.mode != twoPhaseMode || existing.status.GetRolledBack() != nil ||
			!proto.Equal(existing.manifest, manifest)) {
			return nil, ErrTxnConflict
		}
	}
	if request.Primary != nil && existing == nil {
		if err := checkAdmission(next.replayTime, txn); err != nil {
			return nil, err
		}
	}
	minimum := max(next.readFence, txn.StartTs)
	if m.policy != nil {
		// A prior standalone Publish or source retirement can advance a
		// private queue without changing the latest public version.
		minimum = max(minimum, next.lastCommit)
	}
	if minimum == math.MaxUint64 {
		return nil, ErrTxnConflict
	}
	minimum++
	var responseMinimum uint64
	var guarded bool
	observed := *next
	for _, key := range keys {
		op := ops[key]
		hash, err := prewriteHash(request, op)
		if err != nil {
			return nil, err
		}
		hold, err := loadIntent(ctx, snapshot, txn.Keyspace, []byte(key))
		if err != nil {
			return nil, err
		}
		if hold != nil {
			if !proto.Equal(hold.txn, txn) || hold.hash != hash {
				return nil, ErrTxnConflict
			}
			responseMinimum = max(responseMinimum, hold.minimum)
			continue
		}
		decidedMinimum, err := decidedIntent(snapshot, txn, []byte(key), hash)
		if err != nil {
			return nil, err
		}
		if decidedMinimum != 0 {
			responseMinimum = max(responseMinimum, decidedMinimum)
			continue
		}
		if next.rangeGuard || txn.StartTs <= next.phaseFloor || existing != nil && existing.status.GetCommitted() != nil {
			return nil, ErrTxnConflict
		}
		current, err := checkCurrent(ctx, snapshot, txn, []byte(key))
		if err != nil {
			return nil, err
		}
		if op.check != nil && len(op.check.Check.ReadView) > 0 {
			if baseIntents != 0 {
				return nil, ErrTxnConflict
			}
			guarded = true
		}
		if op.check != nil && !guardMatches(op.check.Check, current, observed, request.Target, txn.Keyspace) {
			// A prepared response is all-or-nothing within a participant.
			batch.Reset()
			next.intents, next.outbox = baseIntents, baseOutbox
			return &cluster.PrewriteResponse{
				Result: &cluster.PrewriteResponse_ConditionFailed{ConditionFailed: &kv.ConditionFailed{CheckIndex: op.check.RequestIndex}},
			}, nil
		}
		if err := m.enqueue(batch, next, snapshot, txn, op.mutation, nil, current, 0, nil, &messageWork); err != nil {
			return nil, err
		}
		err = storeIntent(batch, []byte(key), intentRecord{txn: txn, hash: hash, minimum: minimum, mutation: op.mutation})
		if err != nil {
			return nil, err
		}
		next.intents++
		responseMinimum = max(responseMinimum, minimum)
	}
	if guarded {
		next.rangeGuard = true
	}
	if manifest != nil && existing == nil {
		record := primaryRecord{mode: twoPhaseMode, txn: txn, minimum: responseMinimum, manifest: manifest, status: pendingStatus()}
		if err := storePrimary(batch, record); err != nil {
			return nil, err
		}
	}
	prepared := &cluster.Prepared{MinCommitTs: responseMinimum}
	if len(request.PrimaryPutDigest) != 0 {
		prepared.Receipt = contract.SecondaryReceipt(txn, request.PrimaryPutDigest, request.WriteSet.Mutations[0], responseMinimum)
		if prepared.Receipt == nil {
			return nil, ErrInvalid
		}
	}
	return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_Prepared{Prepared: prepared}}, nil
}

func validateFinish(request *cluster.FinishPrimaryRequest) error {
	txn := request.GetTransaction()
	switch decision := request.GetDecision().(type) {
	case *cluster.FinishPrimaryRequest_Commit:
		if err := validateTxn(request.GetTarget(), txn); err != nil {
			return err
		}
		if decision.Commit.GetCommitTs() > txn.StartTs {
			return nil
		}
	case *cluster.FinishPrimaryRequest_Rollback:
		if check := decision.Rollback.GetConditionFailed(); check != nil && (check.CheckIndex >= MaxOperations || txn.GetStartTs() == 0 || decision.Rollback.GetMode() != cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR) {
			return ErrInvalid
		}
		mode := decision.Rollback.GetMode()
		if mode == cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR {
			return validateAnyTxn(request.GetTarget(), txn)
		}
		if mode == cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED {
			return validateTxn(request.GetTarget(), txn)
		}
	}
	return ErrInvalid
}

func (m *Machine) applyFinish(batch *tarp.WriteBatch, next *state, req *cluster.FinishPrimaryRequest, expired bool) (*cluster.FinishPrimaryResponse, error) {
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	return m.applyFinishWithView(batch, next, snapshotReader{snapshot}, req, expired)
}

func (m *Machine) applyFinishWithView(batch txnWrites, next *state, snapshot mvccReader, req *cluster.FinishPrimaryRequest, expired bool) (*cluster.FinishPrimaryResponse, error) {
	if err := validateFinish(req); err != nil {
		return nil, err
	}
	if err := m.checkActiveTarget(req.Target); err != nil {
		return nil, err
	}
	txn := req.Transaction
	if err := m.owns(txn.Keyspace, txn.PrimaryKey); err != nil {
		return nil, err
	}
	record, err := loadPrimary(context.Background(), snapshot, txn)
	if err != nil {
		return nil, err
	}
	if record != nil && record.status.GetPending() == nil {
		return &cluster.FinishPrimaryResponse{Status: record.status}, nil
	}
	mode := req.GetRollback().GetMode()
	if record == nil {
		// Only the global seal rules out a still-live secondary. A delayed
		// rollback must never replace a collected commit.
		if txn.StartTs != 0 && txn.StartTs <= next.retiredThrough {
			return nil, ErrOperationExpired
		}
		if txn.StartTs == 0 && len(txn.OperationId) > 0 && next.replayTime != 0 && errors.Is(checkAdmission(next.replayTime, txn), ErrOperationExpired) {
			return nil, ErrOperationExpired
		}
		if mode != cluster.RollbackMode_ROLLBACK_MODE_COORDINATOR &&
			!(mode == cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED && expired && txn.GetStartTs() != 0) {
			return &cluster.FinishPrimaryResponse{Status: unknownStatus()}, nil
		}
		var minimum uint64
		if txn.GetStartTs() == 0 {
			minimum = max(next.readFence, next.lastCommit, next.phaseFloor)
		}
		record = &primaryRecord{txn: txn, minimum: minimum, status: abortedStatus()}
		record.status.GetRolledBack().ConditionFailed = req.GetRollback().GetConditionFailed()
		return &cluster.FinishPrimaryResponse{Status: record.status}, storePrimary(batch, *record)
	}
	if mode == cluster.RollbackMode_ROLLBACK_MODE_IF_EXPIRED && !expired {
		return &cluster.FinishPrimaryResponse{Status: record.status}, nil
	}
	commit := req.GetCommit().GetCommitTs()
	if commit != 0 {
		if commit < record.minimum {
			return nil, ErrTxnConflict
		}
		record.status = committedStatus(commit)
	} else {
		record.status = abortedStatus()
		record.status.GetRolledBack().ConditionFailed = req.GetRollback().GetConditionFailed()
	}
	if err := m.resolveKey(batch, next, snapshot, txn, txn.PrimaryKey, commit); err != nil {
		return nil, err
	}
	return &cluster.FinishPrimaryResponse{Status: record.status}, storePrimary(batch, *record)
}

func SingleResolveRequest(target *cluster.ShardTarget, txn *cluster.TxnRef, keys [][]byte) *cluster.ResolveLocksRequest {
	return &cluster.ResolveLocksRequest{
		Target:  target,
		Entries: []*cluster.ResolveLocksEntry{{Transaction: txn, Keys: keys}},
	}
}

func validateResolveEntry(target *cluster.ShardTarget, entry *cluster.ResolveLocksEntry) error {
	if entry == nil {
		return ErrInvalid
	}
	txn := entry.GetTransaction()
	if err := validateTxn(target, txn); err != nil {
		return err
	}
	if len(entry.Keys) == 0 {
		return ErrInvalid
	}
	if len(entry.Keys) > MaxOperations {
		return ErrTooLarge
	}
	keys := make(map[string]bool, len(entry.Keys))
	for _, key := range entry.Keys {
		if !validLogicalKey(key) || keys[string(key)] || bytes.Equal(key, txn.PrimaryKey) {
			return ErrInvalid
		}
		keys[string(key)] = true
	}
	if c := entry.GetPushedPrimaryStatus().GetCommitted(); c != nil && c.GetCommitTs() <= txn.StartTs {
		return ErrInvalid
	}
	return nil
}

func validateResolve(request *cluster.ResolveLocksRequest) error {
	if len(request.GetEntries()) != 1 {
		return ErrInvalid
	}
	return validateResolveEntry(request.GetTarget(), request.Entries[0])
}

func (m *Machine) checkResolution(request *cluster.ResolveLocksRequest) error {
	if err := validateResolve(request); err != nil {
		return err
	}
	if err := m.checkActiveTarget(request.Target); err != nil {
		return err
	}
	return m.checkResolutionKeys(request)
}

func (m *Machine) checkResolutionEntryKeys(entry *cluster.ResolveLocksEntry) error {
	keyspace := entry.GetTransaction().GetKeyspace()
	for _, key := range entry.GetKeys() {
		if err := m.owns(keyspace, key); err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) checkResolutionKeys(request *cluster.ResolveLocksRequest) error {
	for _, entry := range request.GetEntries() {
		if err := m.checkResolutionEntryKeys(entry); err != nil {
			return err
		}
	}
	return nil
}

func (m *Machine) applyResolve(batch *tarp.WriteBatch, next *state, payload []byte) error {
	snapshot, err := m.persistedSnapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	return m.applyResolveWithView(batch, next, snapshotReader{snapshot}, payload)
}

func (m *Machine) applyResolveWithView(batch txnWrites, next *state, snapshot mvccReader, payload []byte) error {
	if len(payload) < 1 {
		return errCorrupt
	}
	var timestamp uint64
	switch payload[0] {
	case 1:
		payload = payload[1:]
	case 2:
		if len(payload) < 9 {
			return errCorrupt
		}
		timestamp, payload = binary.BigEndian.Uint64(payload[1:]), payload[9:]
		if timestamp == 0 {
			return errCorrupt
		}
	default:
		return errCorrupt
	}
	request := new(cluster.ResolveLocksRequest)
	if err := unmarshalCommand(payload, request); err != nil {
		return err
	}
	if err := validateResolve(request); err != nil {
		return err
	}
	if err := m.checkActiveTarget(request.Target); err != nil {
		return err
	}
	entry := request.Entries[0]
	if timestamp != 0 && timestamp <= entry.Transaction.StartTs {
		return ErrInvalid
	}
	if err := m.checkResolutionEntryKeys(entry); err != nil {
		return err
	}
	for _, key := range entry.Keys {
		if err := m.resolveKey(batch, next, snapshot, entry.Transaction, key, timestamp); err != nil {
			return err
		}
	}
	return nil
}

type txnWrites interface {
	Put([]byte, []byte)
	Delete([]byte)
	Reset()
}

func storeKeyDecision(batch txnWrites, decided []byte, timestamp, minimum uint64, hash [32]byte) {
	outcome := binary.BigEndian.AppendUint64([]byte{1}, timestamp)
	outcome = binary.BigEndian.AppendUint64(outcome, minimum)
	batch.Put(decided, append(outcome, hash[:]...))
}

func (m *Machine) resolveKey(batch txnWrites, next *state, snapshot mvccReader, txn *cluster.TxnRef, key []byte, timestamp uint64) error {
	ctx := context.Background()
	decided := decidedKey(txn, key)
	raw, err := lookup(ctx, snapshot, decided)
	if err != nil {
		return err
	}
	if raw != nil {
		decision, err := decodeKeyDecision(raw)
		if err != nil {
			return err
		}
		if decision.commit != timestamp {
			return ErrTxnConflict
		}
		return nil
	}
	hold, err := loadIntent(ctx, snapshot, txn.Keyspace, key)
	if err != nil {
		return err
	}
	exact := hold != nil && proto.Equal(hold.txn, txn)
	var reservation messageReservation
	if exact && hold.mutation != nil {
		reservation, err = m.releaseReservation(batch, next, snapshot, txn, key)
		if err != nil {
			return err
		}
	}
	if !exact && timestamp == 0 && txn.StartTs <= next.phaseFloor {
		// The caller authenticated the exact primary rollback. With admission
		// sealed, this no-op need not write another anti-prewrite marker.
		return nil
	}
	if timestamp != 0 {
		if !exact || timestamp < hold.minimum {
			return ErrTxnConflict
		}
		if hold.mutation != nil {
			current, err := checkCurrent(ctx, snapshot, txn, key)
			if err != nil {
				return err
			}
			if err := m.enqueue(batch, next, snapshot, txn, hold.mutation, nil, current, timestamp, &reservation, nil); err != nil {
				return err
			}
			applyVersion(batch, next, txn.Keyspace, hold.mutation, current, timestamp)
		}
	}
	if exact {
		if next.intents == 0 {
			return errCorrupt
		}
		next.intents--
		if next.intents == 0 {
			next.rangeGuard = false
		}
		batch.Delete(addressKey(intentFamily, txn.Keyspace, key))
	}
	var minimum uint64
	var hash [32]byte
	if exact {
		minimum, hash = hold.minimum, hold.hash
	}
	if timestamp != 0 || txn.StartTs > next.phaseFloor {
		storeKeyDecision(batch, decided, timestamp, minimum, hash)
	}
	return nil
}
