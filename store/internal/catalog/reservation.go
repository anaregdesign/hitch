package catalog

import (
	"encoding/binary"
	"errors"
	"math"
)

func TimestampReservationCommand(count uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{ReserveTimestampsCommand}, count)
}

func TimestampReservationFloorCommand(count, minAfter uint64) []byte {
	raw := TimestampReservationCommand(count)
	if minAfter == 0 {
		return raw
	}
	return binary.BigEndian.AppendUint64(raw, minAfter)
}

func TimestampReservation(result []byte, count uint64) (first, upper uint64, err error) {
	return TimestampReservationAfter(result, count, 0)
}

func TimestampReservationAfter(result []byte, count, minAfter uint64) (first, upper uint64, err error) {
	if len(result) == 1 && result[0] == 0 {
		return 0, 0, ErrExhausted
	}
	if len(result) == 16 {
		first, upper = binary.BigEndian.Uint64(result[:8]), binary.BigEndian.Uint64(result[8:])
		if first > minAfter && first != 0 && upper < math.MaxUint64 && upper >= first && upper-first+1 == count {
			return first, upper, nil
		}
	}
	return 0, 0, errors.New("invalid catalog reservation outcome")
}
