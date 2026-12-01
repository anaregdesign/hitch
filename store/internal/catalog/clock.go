package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/anaregdesign/tarp"
)

const (
	BarrierCommand  byte = 1
	AllocateCommand byte = 2
)

var (
	formatKey = []byte("hitch/catalog/format")
	stateKey  = []byte("hitch/catalog/clock")
	readyKey  = []byte("hitch/catalog/bootstrapped")
	format    = []byte("hitch-catalog-v1\x00")

	ErrExhausted = errors.New("timestamp space exhausted")
)

// Clock records the applied index, timestamp and last command in one batch.
type Clock struct {
	mu      sync.Mutex
	db      *tarp.DB
	applied uint64
	value   uint64
	command byte
}

func Open(dir string, bootstrapIdentity []byte, requireExisting bool) (*Clock, error) {
	var db *tarp.DB
	var err error
	if requireExisting {
		db, err = tarp.OpenExisting(context.Background(), dir, tarp.Options{})
	} else {
		db, err = tarp.Open(dir, tarp.Options{})
	}
	if err != nil {
		return nil, err
	}
	clock := &Clock{db: db}
	if err := clock.load(bootstrapIdentity, requireExisting); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return clock, nil
}

func (c *Clock) load(identity []byte, requireExisting bool) error {
	expected := append(bytes.Clone(format), identity...)
	stored, err := c.db.Get(formatKey)
	switch {
	case errors.Is(err, tarp.ErrNotFound) && requireExisting:
		return errors.New("existing catalog has no format or identity")
	case errors.Is(err, tarp.ErrNotFound):
		if _, err := c.db.Get(stateKey); err == nil {
			return errors.New("catalog state has no format or identity")
		} else if !errors.Is(err, tarp.ErrNotFound) {
			return err
		}
		return c.db.Put(formatKey, expected)
	case err != nil:
		return err
	case !bytes.Equal(stored, expected):
		return errors.New("unsupported catalog format or changed bootstrap identity")
	}
	stored, err = c.db.Get(stateKey)
	if errors.Is(err, tarp.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	index, value, command, err := decodeState(stored)
	if err != nil {
		return err
	}
	c.applied, c.value, c.command = index, value, command
	return nil
}

func (c *Clock) Applied() (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applied, nil
}

func (c *Clock) Apply(index uint64, data []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var command byte
	if len(data) == 1 && (data[0] == BarrierCommand || data[0] == AllocateCommand) {
		command = data[0]
	} else if len(data) != 0 {
		return nil, errors.New("unsupported catalog command")
	}
	if index < c.applied || (index == c.applied && command != c.command) {
		return nil, fmt.Errorf("catalog command at index %d conflicts with applied index %d", index, c.applied)
	}
	if index == c.applied {
		return result(c.value, c.command), nil
	}
	next := c.value
	if command == AllocateCommand && next != math.MaxUint64 {
		// Reserve the final value as the durable exhausted outcome.
		next++
	}
	if err := c.persist(index, next, command); err != nil {
		return nil, err
	}
	return result(next, command), nil
}

func result(value uint64, command byte) []byte {
	if command != AllocateCommand || value == math.MaxUint64 {
		return nil
	}
	return binary.BigEndian.AppendUint64(nil, value)
}

func Timestamp(result []byte) (uint64, error) {
	if len(result) != 8 {
		return 0, ErrExhausted
	}
	return binary.BigEndian.Uint64(result), nil
}

func (c *Clock) Snapshot(index uint64) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if index < c.applied {
		return nil, fmt.Errorf("catalog snapshot index %d precedes state index %d", index, c.applied)
	}
	// A later Raft index can consist only of Raft-internal entries or no-ops.
	return append(bytes.Clone(format), encodeState(index, c.value, c.command)...), nil
}

func (c *Clock) Restore(index uint64, data []byte) error {
	if !bytes.HasPrefix(data, format) {
		return errors.New("unsupported catalog snapshot format")
	}
	applied, value, command, err := decodeState(data[len(format):])
	if err != nil || applied != index {
		return errors.New("catalog snapshot does not match its index")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if index < c.applied || value < c.value {
		return errors.New("catalog snapshot would regress state")
	}
	return c.persist(index, value, command)
}

func (c *Clock) persist(index, value uint64, command byte) error {
	if err := c.db.Put(stateKey, encodeState(index, value, command)); err != nil {
		return err
	}
	c.applied, c.value, c.command = index, value, command
	return nil
}

func encodeState(index, value uint64, command byte) []byte {
	data := binary.BigEndian.AppendUint64(nil, index)
	data = binary.BigEndian.AppendUint64(data, value)
	return append(data, command)
}

func decodeState(data []byte) (uint64, uint64, byte, error) {
	if len(data) != 17 || data[16] > AllocateCommand {
		return 0, 0, 0, errors.New("invalid catalog state encoding")
	}
	return binary.BigEndian.Uint64(data[:8]), binary.BigEndian.Uint64(data[8:16]), data[16], nil
}

func (c *Clock) Close() error {
	return c.db.Close()
}

func (c *Clock) Bootstrapped() (bool, error) {
	_, err := c.db.Get(readyKey)
	if errors.Is(err, tarp.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (c *Clock) MarkBootstrapped() error {
	return c.db.Put(readyKey, []byte{1})
}
