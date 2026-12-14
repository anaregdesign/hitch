package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

// Use a distinct opcode. An implementation that does not understand the
// new message fields must never replay a decision as a pending prewrite.
func prewriteKind(req *cluster.PrewriteRequest) byte {
	if req.GetPrimary().GetCombined() != nil || len(req.GetPrimaryPutDigest()) != 0 {
		return combinedPrewrite
	}
	return prewrite
}

func decodePrewriteCommand(kind byte, payload []byte, req *cluster.PrewriteRequest) error {
	if err := unmarshalCommand(payload, req); err != nil {
		return err
	}
	if kind != prewriteKind(req) {
		return errCorrupt
	}
	return nil
}

func validateCombined(req *cluster.PrewriteRequest) error {
	txn, set := req.Transaction, req.WriteSet
	if len(txn.OperationId) != 0 || len(set.Checks) != 0 || len(set.Mutations) != 1 {
		return ErrInvalid
	}
	put := set.Mutations[0]
	if _, ok := put.Operation.(*kv.Mutation_PutValue); !ok || len(put.Publications) != 0 {
		return ErrInvalid
	}
	if req.Primary == nil {
		if len(req.PrimaryPutDigest) != sha256.Size || bytes.Compare(txn.PrimaryKey, put.Key) >= 0 {
			return ErrInvalid
		}
		return nil
	}
	keys, final := req.Primary.ParticipantKeys, req.Primary.Combined
	if len(req.PrimaryPutDigest) != 0 || len(keys) != 2 || !bytes.Equal(keys[0], txn.PrimaryKey) ||
		!bytes.Equal(keys[1], final.GetReceipt().GetSecondaryKey()) ||
		!contract.CheckSecondaryReceipt(txn, put, final.GetReceipt()) ||
		final.CommitTs < final.Receipt.MinCommitTs {
		return ErrInvalid
	}
	return nil
}

// Bind a secondary lock to the primary effect as well. A duplicate prepare
// cannot substitute a new primary put while reusing the same secondary.
func prewriteHash(req *cluster.PrewriteRequest, op keyOperation) ([32]byte, error) {
	h, err := hashFields(req.Transaction, op.check, op.mutation)
	if err == nil && len(req.PrimaryPutDigest) != 0 {
		h = sha256.Sum256(append(h[:], req.PrimaryPutDigest...))
	}
	return h, err
}

func decisionResponse(status *cluster.PrimaryStatus) *cluster.PrewriteResponse {
	return &cluster.PrewriteResponse{Result: &cluster.PrewriteResponse_Decision{Decision: status}}
}

// applyCombined runs under the same ordered executor as rollback and
// expiry. Ownership, authenticated receipt shape and local bounds have
// already been validated. A replicated terminal result takes precedence
// over checks on the current version, which can have changed since commit.
func (m *Machine) applyCombined(batch txnWrites, next *state, view mvccReader, req *cluster.PrewriteRequest, prior *primaryRecord) (*cluster.PrewriteResponse, error) {
	txn, final := req.Transaction, req.Primary.Combined
	if prior != nil {
		if prior.status.GetRolledBack() != nil {
			return decisionResponse(prior.status), nil
		}
		if prior.mode != twoPhaseMode || prior.status.GetCommitted().GetCommitTs() != final.CommitTs ||
			!proto.Equal(prior.manifest, req.Primary) {
			return nil, ErrTxnConflict
		}
		return decisionResponse(prior.status), nil
	}
	if txn.StartTs <= next.phaseFloor || txn.StartTs <= next.retiredThrough ||
		next.rangeGuard || final.CommitTs <= next.readFence || m.policy != nil && final.CommitTs <= next.lastCommit {
		return nil, ErrTxnConflict
	}
	ctx := context.Background()
	key := txn.PrimaryKey
	if hold, err := loadIntent(ctx, view, txn.Keyspace, key); err != nil {
		return nil, err
	} else if hold != nil {
		return nil, ErrTxnConflict
	}
	addr := decidedKey(txn, key)
	if prior, err := lookup(ctx, view, addr); err != nil {
		return nil, err
	} else if prior != nil {
		return nil, ErrTxnConflict
	}
	current, err := checkCurrent(ctx, view, txn, key)
	if err != nil {
		return nil, err
	}
	put := req.WriteSet.Mutations[0]
	hash, err := hashFields(txn, nil, put)
	if err != nil {
		return nil, err
	}
	var work int
	if err := m.enqueue(batch, next, view, txn, put, nil, current, final.CommitTs, nil, &work); err != nil {
		return nil, err
	}
	applyVersion(batch, next, txn.Keyspace, put, current, final.CommitTs)
	storeKeyDecision(batch, addr, final.CommitTs, final.CommitTs, hash)
	status := committedStatus(final.CommitTs)
	record := primaryRecord{mode: twoPhaseMode, txn: txn, manifest: req.Primary, minimum: final.CommitTs, status: status}
	if err := storePrimary(batch, record); err != nil {
		return nil, err
	}
	return decisionResponse(status), nil
}
