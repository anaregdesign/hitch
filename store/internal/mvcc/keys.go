package mvcc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"

	"github.com/anaregdesign/hitch/pb/contract"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

const (
	MinKeyspaceBytes       = 1
	MaxKeyspaceBytes       = 64
	MaxKeyBytes            = 16 << 10
	MaxPhysicalKeyBytes    = MaxKeyspaceBytes + 1 + MaxKeyBytes
	MaxValueBytes          = 512 << 10
	MaxPublicBytes         = 4 << 20
	MaxOperations          = 128
	MaxReadViewBytes       = 128
	AttemptIDBytes         = 16
	minTimestampedKeyBytes = 1 + MinKeyspaceBytes + 1 + 1 + 2 + 8
	maxTimestampedKeyBytes = 1 + MaxKeyspaceBytes + 1 + 2*MaxKeyBytes + 2 + 8
)

var MinPhysicalPosition = []byte{'0', 0}

const (
	versionFamily = byte('v')
	indexFamily   = byte('i')
	intentFamily  = byte('l') // Persisted prefix for transaction intents.
	primaryFamily = byte('p')
	decidedFamily = byte('d')
)

func isKeyspaceLeadByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

func isKeyspaceByte(b byte) bool {
	return isKeyspaceLeadByte(b) || b == '.' || b == '_' || b == '-' || b == '/'
}

func ValidKeyspace(name string) bool {
	if len(name) < MinKeyspaceBytes || len(name) > MaxKeyspaceBytes || !isKeyspaceLeadByte(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		if !isKeyspaceByte(name[i]) {
			return false
		}
	}
	return true
}

func ValidKeyspaceBytes(name []byte) bool {
	if len(name) < MinKeyspaceBytes || len(name) > MaxKeyspaceBytes || !isKeyspaceLeadByte(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		if !isKeyspaceByte(name[i]) {
			return false
		}
	}
	return true
}

func validLogicalKey(key []byte) bool { return len(key) > 0 && len(key) <= MaxKeyBytes }

func SplitPhysicalPosition(position []byte) (keyspace string, key []byte, ok bool) {
	sep := bytes.IndexByte(position, 0)
	if sep < MinKeyspaceBytes || sep > MaxKeyspaceBytes || !ValidKeyspaceBytes(position[:sep]) {
		return "", nil, false
	}
	key = position[sep+1:]
	if len(key) > MaxKeyBytes {
		return "", nil, false
	}
	return string(position[:sep]), key, true
}

func ValidPhysicalPosition(position []byte) bool {
	_, _, ok := SplitPhysicalPosition(position)
	return ok
}

// PhysicalPosition encodes a physical position. An empty key yields the bare Keyspace boundary.
func PhysicalPosition(keyspace string, key []byte) []byte {
	out := make([]byte, 0, len(keyspace)+1+len(key))
	out = append(out, keyspace...)
	out = append(out, 0)
	return append(out, key...)
}

// KeyspaceEnd returns the exclusive upper bound for all physical keys in keyspace.
func KeyspaceEnd(keyspace string) []byte {
	out := make([]byte, 0, len(keyspace)+1)
	out = append(out, keyspace...)
	return append(out, 1)
}

func prefixEnd(prefix []byte) []byte {
	next := bytes.Clone(prefix)
	for i := len(next) - 1; i >= 0; i-- {
		if next[i] != 0xff {
			next[i]++
			return next[:i+1]
		}
	}
	return nil
}

func orderedKey(family byte, keyspace string, key []byte) []byte {
	result := make([]byte, 0, 1+len(keyspace)+1+len(key)+2+8)
	result = append(result, family)
	result = append(result, keyspace...)
	result = append(result, 0)
	for _, b := range key {
		if b == 0 {
			result = append(result, 0, 0xff)
		} else {
			result = append(result, b)
		}
	}
	return append(result, 0, 0)
}

func keyedTimestamp(family byte, keyspace string, key []byte, timestamp uint64) []byte {
	return binary.BigEndian.AppendUint64(orderedKey(family, keyspace, key), timestamp)
}

func addressKey(family byte, keyspace string, key []byte) []byte {
	out := make([]byte, 0, 1+len(keyspace)+1+len(key))
	out = append(out, family)
	out = append(out, keyspace...)
	out = append(out, 0)
	return append(out, key...)
}

func Revision(incarnation []byte, commit uint64) []byte {
	return binary.BigEndian.AppendUint64(bytes.Clone(incarnation), commit)
}

func validateTarget(target *cluster.ShardTarget) error {
	if target.GetShardId() == 0 || target.GetRangeEpoch() == 0 || target.GetMembershipVersion() == 0 ||
		len(target.GetClusterIncarnation()) == 0 || len(target.GetClusterIncarnation()) > 64 {
		return ErrInvalid
	}
	return nil
}

func validateRange(bounds *cluster.PhysicalKeyRange) error {
	if bounds == nil || (bounds.Start != nil && !ValidPhysicalPosition(bounds.Start)) ||
		(bounds.End != nil && !ValidPhysicalPosition(bounds.End)) ||
		(bounds.Start != nil && bounds.End != nil && bytes.Compare(bounds.Start, bounds.End) >= 0) {
		return ErrInvalid
	}
	return nil
}

func Contains(bounds *cluster.PhysicalKeyRange, address []byte) bool {
	return bytes.Compare(address, bounds.GetStart()) >= 0 &&
		(bounds.GetEnd() == nil || bytes.Compare(address, bounds.GetEnd()) < 0)
}

func checkTarget(target, actual *cluster.ShardTarget) error {
	if err := validateTarget(target); err != nil {
		return err
	}
	if !bytes.Equal(target.ClusterIncarnation, actual.ClusterIncarnation) {
		return ErrIncarnation
	}
	if target.ShardId != actual.ShardId || target.RangeEpoch != actual.RangeEpoch ||
		target.MembershipVersion != actual.MembershipVersion {
		return ErrStaleTarget
	}
	return nil
}

func (m *Machine) checkActiveTarget(target *cluster.ShardTarget) error {
	if err := checkTarget(target, m.target); err != nil {
		return err
	}
	if m.state.mergeFenced {
		return ErrStaleTarget
	}
	return nil
}

func (m *Machine) owns(keyspace string, key []byte) error {
	if !ValidKeyspace(keyspace) || !validLogicalKey(key) {
		return ErrInvalid
	}
	if !Contains(m.bounds, PhysicalPosition(keyspace, key)) {
		return ErrWrongShard
	}
	return nil
}

func (m *Machine) scanRange(request *cluster.ScanRequest) error {
	bounds := request.GetPhysicalRange()
	keyspace := request.GetKeyspace()
	if len(request.GetReadView()) > MaxReadViewBytes {
		return ErrReadView
	}
	if bounds == nil || !ValidKeyspace(keyspace) || bounds.Start == nil || bounds.End == nil ||
		request.GetLimit() > MaxOperations {
		return ErrInvalid
	}
	startKS, _, ok := SplitPhysicalPosition(bounds.Start)
	if !ok || startKS != keyspace {
		return ErrInvalid
	}
	if !bytes.Equal(bounds.End, KeyspaceEnd(keyspace)) {
		endKS, _, ok := SplitPhysicalPosition(bounds.End)
		if !ok || endKS != keyspace {
			return ErrInvalid
		}
	}
	if bytes.Compare(bounds.Start, bounds.End) >= 0 {
		return ErrInvalid
	}
	if request.PhysicalAfterKey != nil {
		afterKS, afterKey, ok := SplitPhysicalPosition(request.PhysicalAfterKey)
		if !ok || afterKS != keyspace || len(afterKey) == 0 || !Contains(bounds, request.PhysicalAfterKey) {
			return ErrInvalid
		}
	}
	if !Contains(m.bounds, bounds.Start) ||
		(m.bounds.End != nil && bytes.Compare(bounds.End, m.bounds.End) > 0) {
		return ErrWrongShard
	}
	return nil
}

func validTwoPhaseTxnIdentity(transaction *cluster.TxnRef) bool {
	return transaction.GetStartTs() != 0 && len(transaction.GetAttemptId()) == 0
}

func validOnePhaseTxnIdentity(transaction *cluster.TxnRef) bool {
	return transaction.GetStartTs() == 0 && len(transaction.GetAttemptId()) == AttemptIDBytes
}

func validAnyTxnIdentity(transaction *cluster.TxnRef) bool {
	return validTwoPhaseTxnIdentity(transaction) || validOnePhaseTxnIdentity(transaction)
}

func validateTxnCommon(target *cluster.ShardTarget, transaction *cluster.TxnRef) error {
	if err := validateTarget(target); err != nil {
		return err
	}
	if !ValidKeyspace(transaction.GetKeyspace()) || !validLogicalKey(transaction.GetPrimaryKey()) ||
		len(transaction.GetCoordinatorId()) == 0 || len(transaction.GetCoordinatorId()) > 256 {
		return ErrInvalid
	}
	if id := transaction.OperationId; len(id) != 0 {
		if len(id) != contract.OperationBytes || binary.BigEndian.Uint64(id) == 0 || binary.BigEndian.Uint64(id[8:]) != transaction.StartTs ||
			(transaction.StartTs == 0 && !bytes.Equal(transaction.AttemptId, id[32:48])) {
			return ErrInvalid
		}
	}
	if !bytes.Equal(target.GetClusterIncarnation(), transaction.GetClusterIncarnation()) {
		return ErrIncarnation
	}
	return nil
}

func validateTxn(target *cluster.ShardTarget, transaction *cluster.TxnRef) error {
	if err := validateTxnCommon(target, transaction); err != nil {
		return err
	}
	if !validTwoPhaseTxnIdentity(transaction) {
		return ErrInvalid
	}
	return nil
}

func validateOnePhaseTxn(target *cluster.ShardTarget, transaction *cluster.TxnRef) error {
	if err := validateTxnCommon(target, transaction); err != nil {
		return err
	}
	if !validOnePhaseTxnIdentity(transaction) {
		return ErrInvalid
	}
	return nil
}

func validateAnyTxn(target *cluster.ShardTarget, transaction *cluster.TxnRef) error {
	if err := validateTxnCommon(target, transaction); err != nil {
		return err
	}
	if !validAnyTxnIdentity(transaction) {
		return ErrInvalid
	}
	return nil
}

func validCheck(check *kv.Check) bool {
	if !validLogicalKey(check.GetKey()) {
		return false
	}
	if size := len(check.ReadView); size != 0 && size != 32 {
		return false
	}
	switch condition := check.Condition.(type) {
	case nil:
		return len(check.ReadView) == 32
	case *kv.Check_Existence:
		return condition.Existence == kv.Existence_EXISTENCE_ABSENT || condition.Existence == kv.Existence_EXISTENCE_PRESENT
	case *kv.Check_Revision:
		return len(condition.Revision) > 0
	default:
		return false
	}
}

func validMutation(mutation *kv.Mutation) bool {
	if !validLogicalKey(mutation.GetKey()) {
		return false
	}
	switch operation := mutation.Operation.(type) {
	case *kv.Mutation_PutValue:
		return len(operation.PutValue) <= MaxValueBytes
	case *kv.Mutation_Delete:
		return operation.Delete != nil
	case *kv.Mutation_PublishOnly:
		return operation.PublishOnly != nil
	default:
		return false
	}
}

func validateApply(request *cluster.ApplyRequest) error {
	transaction, apply := request.GetTransaction(), request.GetRequest()
	if err := validateOnePhaseTxn(request.GetTarget(), transaction); err != nil {
		return err
	}
	if apply.GetKeyspace() != transaction.Keyspace || request.GetMinAfterTs() == math.MaxUint64 {
		return ErrInvalid
	}
	if id := transaction.OperationId; len(id) > 0 || len(apply.OperationId) > 0 {
		if (len(apply.OperationId) > 0 && !bytes.Equal(id, apply.OperationId)) ||
			!contract.CheckOperationID(apply, transaction.CoordinatorId, transaction.ClusterIncarnation, id) {
			return ErrInvalid
		}
	}
	return validateApplyBody(apply, transaction.PrimaryKey)
}

func validateApplyBody(apply *kv.ApplyRequest, primary []byte) error {
	operationCount := len(apply.Checks) + len(apply.Mutations)
	if operationCount == 0 {
		return ErrInvalid
	}
	if operationCount > MaxOperations || proto.Size(apply) > MaxPublicBytes {
		return ErrTooLarge
	}
	checks := make(map[string]bool, len(apply.Checks))
	for _, check := range apply.Checks {
		key := string(check.GetKey())
		if !validCheck(check) || checks[key] {
			return ErrInvalid
		}
		checks[key] = true
	}
	mutations := make(map[string]bool, len(apply.Mutations))
	for _, mutation := range apply.Mutations {
		key := string(mutation.GetKey())
		if !validMutation(mutation) || mutations[key] || len(mutation.Publications) > 0 ||
			(mutation.GetPublishOnly() != nil && (operationCount != 1 || len(apply.Publications) != 1)) {
			return ErrInvalid
		}
		mutations[key] = true
	}
	key := string(primary)
	if !checks[key] && !mutations[key] {
		return ErrInvalid
	}
	return nil
}

// ValidateApply checks 1PC request syntax, shard target, and owned key range
// against the published shard state before timestamp batching.
func (m *Machine) ValidateApply(request *cluster.ApplyRequest) error {
	if err := validateApply(request); err != nil {
		return err
	}
	m.readMu.Lock()
	defer m.readMu.Unlock()
	if m.db == nil {
		return errors.New("shard state machine is closed")
	}
	if err := m.checkActiveTarget(request.Target); err != nil {
		return err
	}
	keyspace := request.Transaction.Keyspace
	for _, check := range request.Request.Checks {
		if err := m.owns(keyspace, check.Key); err != nil {
			return err
		}
	}
	for _, mutation := range request.Request.Mutations {
		if err := m.owns(keyspace, mutation.Key); err != nil {
			return err
		}
	}
	return nil
}

// FenceFloor returns the highest published read fence, commit timestamp, or
// phase admission floor on this shard.
func (m *Machine) FenceFloor() uint64 {
	m.readMu.Lock()
	defer m.readMu.Unlock()
	return max(m.state.readFence, m.state.lastCommit, m.state.phaseFloor)
}

var errCorrupt = errors.New("invalid shard state")
