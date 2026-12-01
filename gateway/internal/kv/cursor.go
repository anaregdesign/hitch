package kv

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	"connectrpc.com/connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

const (
	cursorVersion  = 1
	cursorBefore   = 0
	cursorAfter    = 1
	maxIncarnation = 64
)

type position struct {
	key         []byte
	incarnation []byte
	exclusive   bool
}

func rangeDigest(start, end []byte) [sha256.Size]byte {
	hasher := sha256.New()
	for _, key := range [][]byte{start, end} {
		hasher.Write(binary.BigEndian.AppendUint32(nil, uint32(len(key))))
		hasher.Write(key)
	}
	return [sha256.Size]byte(hasher.Sum(nil))
}

func encodeCursor(pos position, id uint32, start, end []byte) []byte {
	mode := byte(cursorBefore)
	if pos.exclusive {
		mode = cursorAfter
	}
	data := []byte{cursorVersion, mode, byte(len(pos.incarnation))}
	data = binary.BigEndian.AppendUint32(data, id)
	digest := rangeDigest(start, end)
	data = append(data, digest[:]...)
	data = append(data, pos.incarnation...)
	return append(data, pos.key...)
}

func parseCursor(data []byte, id uint32, start, end []byte) (position, error) {
	if len(data) == 0 {
		return position{key: start}, nil
	}
	const header = 7 + sha256.Size
	if len(data) < header+5 || data[0] != cursorVersion || data[1] > cursorAfter ||
		binary.BigEndian.Uint32(data[3:7]) != id {
		return position{}, invalidCursor()
	}
	length := int(data[2])
	if length == 0 || length > maxIncarnation || len(data) < header+length+4 || len(data) > header+length+4+maxKeyBytes {
		return position{}, invalidCursor()
	}
	digest := rangeDigest(start, end)
	key := data[header+length:]
	exclusive := data[1] == cursorAfter
	if !bytes.Equal(digest[:], data[7:header]) || binary.BigEndian.Uint32(key) != id ||
		(exclusive && len(key) == 4) || bytes.Compare(key, start) < 0 ||
		(end != nil && bytes.Compare(key, end) >= 0) {
		return position{}, invalidCursor()
	}
	return position{key: key, exclusive: exclusive, incarnation: data[header : header+length]}, nil
}

func invalidCursor() error {
	return detail(connect.CodeInvalidArgument, pb.ErrorReason_ERROR_REASON_INVALID_CURSOR, "invalid Scan continuation")
}
