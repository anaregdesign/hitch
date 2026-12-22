package mvcc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/anaregdesign/hitch/pb/contract"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	commandVersion byte = 2
	fenceGet       byte = iota + 1
	fenceBatch
	fenceScan
	fencePrimary
	onePhase
	prewrite
	finish
	resolve
	_ // Opcode 10 is retired. Never reinterpret its Raft entries.
	setTarget
	recoveryComplete
	provedFenceSplit
	advanceReadFloor
	pruneHistory
	sealPhases
	pruneTerminal
	batchResolve
	batchRecoveryComplete
	provedFenceMerge
	stageMergeChunk
	commitMergeAbsorb
	fenceBackup
	messageUpdate
	_ // Opcode 25 is retired. Never reinterpret its Raft entries.
	topicUpdate
)

const MaxCommandBytes = 7 << 20

var (
	ErrOperationExpired      = errors.New("operation expired; original outcome unavailable")
	ErrInvalid               = errors.New("invalid request")
	ErrTooLarge              = errors.New("request or response exceeds its limit")
	ErrWrongShard            = errors.New("address is outside the shard range")
	ErrStaleTarget           = errors.New("shard target is stale")
	ErrIncarnation           = errors.New("cluster incarnation does not match")
	ErrTxnConflict           = errors.New("transaction conflict")
	ErrReadView              = errors.New("read view changed")
	ErrPending               = errors.New("pending intent affects the read")
	ErrSplitSeedTooLarge     = errors.New("encoded split seed exceeds its limit")
	ErrReadTooOld            = errors.New("read timestamp precedes the retained MVCC history")
	ErrPhaseSealed           = errors.New("transaction start precedes the admission floor")
	ErrSplitExpired          = errors.New("automatic pre-fence admission expired")
	ErrStaleOnePhaseCommitTs = errors.New("one-phase commit timestamp lost local fence race")
	ErrMergeNotQuiesced      = errors.New("merge source has open intents or pending recovery work")
	ErrMergeQuiesceExpired   = errors.New("merge quiesce window expired before fencing")
	ErrMergeClearing         = errors.New("merge staging must continue clearing the frozen range")
	ErrMergeMismatch         = errors.New("merge chunk or digest does not match staged state")
	ErrAckCondition          = errors.New("ACK effect condition failed")
	ErrAckPlacement          = errors.New("ACK effects must belong to the Topic shard")
	ErrStaleMessageTimestamp = errors.New("Outbox retirement timestamp lost local fence race")
)

var outcomes = []error{nil, ErrInvalid, ErrTooLarge, ErrWrongShard, ErrStaleTarget, ErrIncarnation, ErrTxnConflict, ErrReadView, ErrPending, ErrSplitSeedTooLarge, ErrReadTooOld, ErrPhaseSealed, ErrSplitExpired, ErrStaleOnePhaseCommitTs, ErrMergeNotQuiesced, ErrMergeQuiesceExpired, ErrMergeMismatch, ErrOperationExpired, ErrMergeClearing, ErrAckCondition, ErrAckPlacement, ErrStaleMessageTimestamp}

// CheckOutcome checks the replicated outcome. Machine.Apply errors report
// storage or command corruption, which must stop the replica's state machine.
func CheckOutcome(outcome []byte) error {
	if len(outcome) == 0 || int(outcome[0]) >= len(outcomes) {
		return errors.New("invalid replicated outcome")
	}
	return outcomes[outcome[0]]
}

func marshalOutcome(message proto.Message, failure error) ([]byte, error) {
	if failure != nil {
		for code, known := range outcomes[1:] {
			if errors.Is(failure, known) {
				return []byte{byte(code + 1)}, nil
			}
		}
		return nil, failure
	}
	if message == nil {
		return []byte{0}, nil
	}
	return proto.MarshalOptions{Deterministic: true}.MarshalAppend([]byte{0}, message)
}

func command(kind byte, extra []byte, message proto.Message) ([]byte, error) {
	header := append([]byte{commandVersion, kind}, extra...)
	canonical := proto.Clone(message)
	clearUnknown(canonical.ProtoReflect())
	raw, err := proto.MarshalOptions{Deterministic: true}.MarshalAppend(header, canonical)
	if err == nil && len(raw) > MaxCommandBytes {
		err = ErrTooLarge
	}
	if err != nil {
		return nil, err
	}
	return raw, nil
}

func clearUnknown(message protoreflect.Message) {
	if !message.IsValid() {
		return
	}
	message.SetUnknown(nil)
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Message() == nil {
			return true
		}
		switch {
		case field.IsMap():
			if field.MapValue().Message() != nil {
				value.Map().Range(func(_ protoreflect.MapKey, item protoreflect.Value) bool {
					clearUnknown(item.Message())
					return true
				})
			}
		case field.IsList():
			list := value.List()
			for index := 0; index < list.Len(); index++ {
				clearUnknown(list.Get(index).Message())
			}
		default:
			clearUnknown(value.Message())
		}
		return true
	})
}

// ReadFenceCommand encodes a replicated read fence for the given timestamp and request.
func ReadFenceCommand(ts uint64, request proto.Message) ([]byte, error) {
	if ts == 0 {
		return nil, ErrInvalid
	}
	var kind byte
	switch request.(type) {
	case *cluster.GetRequest:
		kind = fenceGet
	case *cluster.BatchGetRequest:
		kind = fenceBatch
	case *cluster.ScanRequest:
		kind = fenceScan
	case *cluster.GetPrimaryStatusRequest:
		kind = fencePrimary
	case *cluster.ExportBackupRangeRequest:
		kind = fenceBackup
	default:
		return nil, ErrInvalid
	}
	return command(kind, binary.BigEndian.AppendUint64(nil, ts), request)
}

// BackupReadFenceCommand encodes a non-blocking read fence at request.BackupTs for online range export.
func BackupReadFenceCommand(request *cluster.ExportBackupRangeRequest) ([]byte, error) {
	if err := validateBackupExportRequest(request); err != nil {
		return nil, err
	}
	return ReadFenceCommand(request.BackupTs, request)
}

func ApplyCommand(request *cluster.ApplyRequest, commitTs uint64) ([]byte, error) {
	if commitTs == 0 || commitTs <= request.GetMinAfterTs() {
		return nil, ErrInvalid
	}
	if err := validateApply(request); err != nil {
		return nil, err
	}
	return command(onePhase, binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, uint64(time.Now().UnixMilli())), commitTs), request)
}

func DecodeApply(outcome []byte) (*cluster.ApplyResponse, error) {
	return decodeOutcome(outcome, new(cluster.ApplyResponse))
}

func PrewriteCommand(request *cluster.PrewriteRequest) ([]byte, error) {
	if err := validatePrewrite(request); err != nil {
		return nil, err
	}
	return command(prewrite, binary.BigEndian.AppendUint64(nil, uint64(time.Now().UnixMilli())), request)
}

func DecodePrewrite(outcome []byte) (*cluster.PrewriteResponse, error) {
	return decodeOutcome(outcome, new(cluster.PrewriteResponse))
}

// FinishPrimaryCommand carries the proposing leader's eligibility decision
// for lease expiry. Other replicas only evaluate deterministic state.
func FinishPrimaryCommand(request *cluster.FinishPrimaryRequest, expiryAuthorized bool) ([]byte, error) {
	if err := ValidateFinishPrimary(request); err != nil {
		return nil, err
	}
	flag := byte(0)
	if expiryAuthorized {
		flag = 1
	}
	return command(finish, []byte{flag}, request)
}

func DecodeFinishPrimary(outcome []byte) (*cluster.FinishPrimaryResponse, error) {
	return decodeOutcome(outcome, new(cluster.FinishPrimaryResponse))
}

func ResolveCommand(request *cluster.ResolveLocksRequest, status *cluster.PrimaryStatus) ([]byte, error) {
	if err := validateResolve(request); err != nil {
		return nil, err
	}
	entry := request.GetEntries()[0]
	var outcome []byte
	switch {
	case status.GetRolledBack() != nil:
		outcome = []byte{1}
	case status.GetCommitted().GetCommitTs() > entry.GetTransaction().GetStartTs():
		outcome = binary.BigEndian.AppendUint64([]byte{2}, status.GetCommitted().GetCommitTs())
	default:
		return nil, ErrPending
	}
	canonical := &cluster.ResolveLocksRequest{
		Target: request.GetTarget(),
		Entries: []*cluster.ResolveLocksEntry{{
			Transaction: entry.GetTransaction(),
			Keys:        entry.GetKeys(),
		}},
	}
	return command(resolve, outcome, canonical)
}

func DecodeResolve(outcome []byte) (*cluster.ResolveLocksResponse, error) {
	return decodeOutcome(outcome, new(cluster.ResolveLocksResponse))
}

func decodeOutcome[T proto.Message](outcome []byte, result T) (T, error) {
	if err := CheckOutcome(outcome); err != nil {
		var zero T
		return zero, err
	}
	return result, proto.Unmarshal(outcome[1:], result)
}

func unmarshalCommand(raw []byte, message proto.Message) error {
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, message); err != nil {
		return fmt.Errorf("decode replicated command: %w", err)
	}
	return nil
}

// The leader records admission time once in the command. Replicas and
// recovery must never consult their clocks while replaying the log.
func admissionTime(next *state, kind byte, payload []byte) ([]byte, error) {
	if kind != onePhase && kind != prewrite {
		return payload, nil
	}
	if len(payload) < 8 {
		return nil, errCorrupt
	}
	next.replayTime = max(next.replayTime, binary.BigEndian.Uint64(payload))
	return payload[8:], nil
}

const admissionMillis = 60_000

// Compensate for the maximum endpoint error at observation and retirement.
const maxClockErrorMillis = 5_000
const receiptMillis = 600_000 + 2*maxClockErrorMillis

func checkAdmission(now uint64, txn *cluster.TxnRef) error {
	id := txn.OperationId
	if len(id) == 0 {
		return nil
	}
	if len(id) != contract.OperationBytes || binary.BigEndian.Uint64(id[8:]) != txn.StartTs {
		return ErrInvalid
	}
	issued := binary.BigEndian.Uint64(id)
	if issued == 0 || (issued > now && issued-now > maxClockErrorMillis) {
		return ErrInvalid
	}
	if now >= issued && now-issued >= admissionMillis {
		return ErrOperationExpired
	}
	return nil
}
