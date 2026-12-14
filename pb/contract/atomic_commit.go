package contract

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

// PutDigest binds a plain put, including an empty value. Other effects use
// the ordinary transaction protocol.
func PutDigest(m *kv.Mutation) []byte {
	put, ok := m.GetOperation().(*kv.Mutation_PutValue)
	if !ok || put == nil || len(m.Key) == 0 || len(m.Publications) != 0 {
		return nil
	}
	h := sha256.New()
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(m.Key))))
	h.Write(m.Key)
	h.Write(put.PutValue)
	return h.Sum(nil)
}

// receiptBinding is a consistency check. The authenticated coordinator is
// trusted to relay only receipts returned by a durable secondary prepare.
func receiptBinding(txn *cluster.TxnRef, primary []byte, r *cluster.SecondaryReceipt) []byte {
	if txn.GetStartTs() == 0 || len(txn.OperationId) != 0 || len(txn.PrimaryKey) == 0 ||
		len(primary) != sha256.Size || r.GetMinCommitTs() <= txn.StartTs ||
		len(r.GetSecondaryPutDigest()) != sha256.Size || bytes.Compare(txn.PrimaryKey, r.SecondaryKey) >= 0 {
		return nil
	}
	ref, err := (proto.MarshalOptions{Deterministic: true}).Marshal(txn)
	if err != nil {
		return nil
	}
	h := sha256.New()
	h.Write([]byte("hitch/secondary-receipt"))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(ref))))
	h.Write(ref)
	h.Write(primary)
	h.Write(r.SecondaryPutDigest)
	h.Write(binary.BigEndian.AppendUint64(nil, r.MinCommitTs))
	h.Write(r.SecondaryKey)
	return h.Sum(nil)
}

// SecondaryReceipt binds both effects and the lower bound returned by the
// secondary. The coordinator can recompute it using the original request.
func SecondaryReceipt(txn *cluster.TxnRef, primary []byte, secondary *kv.Mutation, minimum uint64) *cluster.SecondaryReceipt {
	r := &cluster.SecondaryReceipt{
		SecondaryKey:       bytes.Clone(secondary.GetKey()),
		SecondaryPutDigest: PutDigest(secondary),
		MinCommitTs:        minimum,
	}
	r.Binding = receiptBinding(txn, primary, r)
	if len(r.Binding) == 0 {
		return nil
	}
	return r
}

// CheckSecondaryReceipt checks the forwarded receipt against the local put.
func CheckSecondaryReceipt(txn *cluster.TxnRef, primary *kv.Mutation, r *cluster.SecondaryReceipt) bool {
	return len(r.GetBinding()) == sha256.Size && bytes.Equal(txn.GetPrimaryKey(), primary.GetKey()) &&
		bytes.Equal(receiptBinding(txn, PutDigest(primary), r), r.Binding)
}
