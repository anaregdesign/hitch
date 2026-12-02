package kv

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

const (
	cursorVersion              = 1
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

func encodeScanCursor(cursor scanCursor, id uint32, start, end []byte) []byte {
	mode := byte(cursorBefore)
	if cursor.exclusive {
		mode = cursorAfter
	}
	data := []byte{cursorVersion, mode, byte(len(cursor.incarnation))}
	data = binary.BigEndian.AppendUint32(data, id)
	digest := scanRangeDigest(start, end)
	data = append(data, digest[:]...)
	data = append(data, cursor.incarnation...)
	return append(data, cursor.position...)
}

func parseScanCursor(data []byte, id uint32, start, end []byte) (scanCursor, error) {
	if len(data) == 0 {
		return scanCursor{position: start}, nil
	}
	const header = 7 + sha256.Size
	if len(data) < header+5 || data[0] != cursorVersion || data[1] > cursorAfter ||
		binary.BigEndian.Uint32(data[3:7]) != id {
		return scanCursor{}, invalidScanCursor()
	}
	length := int(data[2])
	if length == 0 || length > maxClusterIncarnationBytes || len(data) < header+length+4 || len(data) > header+length+4+maxKeyBytes {
		return scanCursor{}, invalidScanCursor()
	}
	digest := scanRangeDigest(start, end)
	position := data[header+length:]
	exclusive := data[1] == cursorAfter
	if !bytes.Equal(digest[:], data[7:header]) || binary.BigEndian.Uint32(position) != id ||
		(exclusive && len(position) == 4) || bytes.Compare(position, start) < 0 ||
		(end != nil && bytes.Compare(position, end) >= 0) {
		return scanCursor{}, invalidScanCursor()
	}
	return scanCursor{position: position, exclusive: exclusive, incarnation: data[header : header+length]}, nil
}

func invalidScanCursor() error {
	return detail(connect.CodeInvalidArgument, pb.ErrorReason_ERROR_REASON_INVALID_CURSOR, "invalid Scan continuation")
}
