package kv

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

const (
	cursorVersion              = 2
	cursorBefore               = 0
	cursorAfter                = 1
	maxClusterIncarnationBytes = 64
)

// scanCursor holds the resume position encoded in a Scan page token.
type scanCursor struct {
	position    []byte
	incarnation []byte
	exclusive   bool
}

func scanRangeDigest(start, end []byte) [sha256.Size]byte {
	hasher := sha256.New()
	for _, key := range [][]byte{start, end} {
		hasher.Write(binary.BigEndian.AppendUint32(nil, uint32(len(key))))
		hasher.Write(key)
	}
	return [sha256.Size]byte(hasher.Sum(nil))
}

func encodeScanCursor(cursor scanCursor, keyspace string, start, end []byte) []byte {
	mode := byte(cursorBefore)
	if cursor.exclusive {
		mode = cursorAfter
	}
	digest := scanRangeDigest(start, end)
	data := make([]byte, 0, 4+len(keyspace)+sha256.Size+len(cursor.incarnation)+len(cursor.position))
	data = append(data, cursorVersion, mode, byte(len(cursor.incarnation)), byte(len(keyspace)))
	data = append(data, keyspace...)
	data = append(data, digest[:]...)
	data = append(data, cursor.incarnation...)
	return append(data, cursor.position...)
}

func parseScanCursor(data []byte, keyspace string, start, end []byte) (scanCursor, error) {
	if len(data) == 0 {
		return scanCursor{position: start}, nil
	}
	if len(data) < 4+MinKeyspaceBytes+sha256.Size+1+MinKeyspaceBytes+1 || data[0] != cursorVersion || data[1] > cursorAfter {
		return scanCursor{}, invalidScanCursor()
	}
	incLen := int(data[2])
	ksLen := int(data[3])
	if incLen == 0 || incLen > maxClusterIncarnationBytes || ksLen < MinKeyspaceBytes || ksLen > MaxKeyspaceBytes {
		return scanCursor{}, invalidScanCursor()
	}
	digestStart := 4 + ksLen
	incStart := digestStart + sha256.Size
	posStart := incStart + incLen
	if len(data) < posStart+ksLen+1 || len(data) > posStart+ksLen+1+maxKeyBytes {
		return scanCursor{}, invalidScanCursor()
	}
	if !ValidKeyspace(keyspace) || string(data[4:digestStart]) != keyspace {
		return scanCursor{}, invalidScanCursor()
	}
	digest := scanRangeDigest(start, end)
	if !bytes.Equal(digest[:], data[digestStart:incStart]) {
		return scanCursor{}, invalidScanCursor()
	}
	position := data[posStart:]
	exclusive := data[1] == cursorAfter
	posKeyspace, logicalKey, ok := SplitPhysicalPosition(position)
	if !ok || posKeyspace != keyspace ||
		(exclusive && len(logicalKey) == 0) ||
		bytes.Compare(position, start) < 0 ||
		(end != nil && bytes.Compare(position, end) >= 0) {
		return scanCursor{}, invalidScanCursor()
	}
	return scanCursor{position: bytes.Clone(position), exclusive: exclusive, incarnation: bytes.Clone(data[incStart:posStart])}, nil
}

func invalidScanCursor() error {
	return detail(CodeInvalidArgument, pb.ErrorReason_ERROR_REASON_INVALID_CURSOR, "invalid Scan continuation")
}
