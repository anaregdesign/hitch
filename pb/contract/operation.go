package contract

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"

	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

// An operation belongs to one authenticated coordinator. The coordinator is
// responsible for allocating a unique start timestamp for a two-phase attempt.
// The digest detects reuse of a token for different input. It is not a credential.
const OperationBytes = 64

func operationDigest(req *kv.ApplyRequest, subject string, incarnation, header []byte) ([]byte, error) {
	normalized := proto.CloneOf(req)
	normalized.OperationId = nil
	preimage := binary.BigEndian.AppendUint64(nil, uint64(len(incarnation)))
	preimage = append(preimage, incarnation...)
	preimage = binary.BigEndian.AppendUint64(preimage, uint64(len(subject)))
	preimage = append(preimage, subject...)
	preimage = append(preimage, header...)
	data, err := (proto.MarshalOptions{Deterministic: true}).MarshalAppend(preimage, normalized)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	return sum[:], nil
}

// NewOperationID binds the caller, issuance time, immutable transaction mode,
// incarnation and exact operation before the first write can be dispatched.
func NewOperationID(req *kv.ApplyRequest, subject string, incarnation []byte, issued, start uint64) ([]byte, error) {
	if req == nil || len(req.OperationId) != 0 || issued == 0 || len(incarnation) == 0 {
		return nil, errors.New("invalid operation scope")
	}
	header := make([]byte, 32, OperationBytes)
	binary.BigEndian.PutUint64(header, issued)
	binary.BigEndian.PutUint64(header[8:], start)
	if _, err := rand.Read(header[16:]); err != nil {
		return nil, err
	}
	digest, err := operationDigest(req, subject, incarnation, header)
	if err != nil {
		return nil, err
	}
	return append(header, digest...), nil
}

func CheckOperationID(req *kv.ApplyRequest, subject string, incarnation, id []byte) bool {
	if req == nil || len(id) != OperationBytes || binary.BigEndian.Uint64(id) == 0 {
		return false
	}
	expected, err := operationDigest(req, subject, incarnation, id[:32])
	return err == nil && bytes.Equal(expected, id[32:])
}
