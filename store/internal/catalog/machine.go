package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/checkpoint"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

const (
	BarrierCommand           byte = 1
	AllocateCommand          byte = 2
	submitCommand            byte = 3
	reconcileCommand         byte = 4
	AllocateOnePhaseCommand  byte = 5
	phaseCommand             byte = 6
	automaticCommand         byte = 7
	ReserveTimestampsCommand byte = 8
	protocolCommand          byte = 9
	backupCommand            byte = 10
	maxCatalogCommand        byte = backupCommand

	MaxSnapshotBytes   = 64 << 20
	MaxTimestampWindow = 65536
)

var (
	formatKey  = []byte("hitch/catalog/format")
	stateKey   = []byte("hitch/catalog/clock")
	outcomeKey = []byte("hitch/catalog/outcome")
	readyKey   = []byte("hitch/catalog/bootstrapped")
	format     = []byte("hitch-catalog-v2\x00")

	ErrExhausted = errors.New("timestamp space exhausted")
)

// Machine applies and persists the catalog Raft group's timestamp and topology commands.
type Machine struct {
	mu                 sync.Mutex
	db                 *tarp.DB
	dbMetrics          telemetry.TarpDatabase
	applied            uint64
	timestampHighWater uint64
	command            byte
	outcome            []byte
	topology           *topology
}

func Open(dir string, bootstrapIdentity []byte, requireExisting bool, dbMetrics telemetry.TarpDatabase) (*Machine, error) {
	var db *tarp.DB
	var err error
	options := dbMetrics.Options(tarp.Options{})
	if requireExisting {
		db, err = tarp.OpenExisting(context.Background(), dir, options)
	} else {
		db, err = tarp.Open(dir, options)
	}
	if err != nil {
		return nil, err
	}
	dbMetrics.Track(db)
	machine := &Machine{db: db, dbMetrics: dbMetrics}
	if err := machine.load(bootstrapIdentity, requireExisting); err != nil {
		return nil, errors.Join(err, machine.Close())
	}
	return machine, nil
}

func (c *Machine) load(identity []byte, requireExisting bool) error {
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
	switch {
	case err == nil:
		index, value, command, err := decodeState(stored)
		if err != nil {
			return err
		}
		c.applied, c.timestampHighWater, c.command = index, value, command
	case !errors.Is(err, tarp.ErrNotFound):
		return err
	}
	stored, err = c.db.Get(outcomeKey)
	switch {
	case err == nil:
		c.outcome = stored
	case !errors.Is(err, tarp.ErrNotFound):
		return err
	}
	var rows []catalogRow
	for entry, err := range c.db.ScanRange(context.Background(), topologyPrefix, []byte{topologyPrefix[0] + 1}) {
		if err != nil {
			return err
		}
		rows = append(rows, catalogRow{key: entry.Key, value: entry.Value})
	}
	c.topology, err = readTopology(rows)
	if err == nil && c.topology != nil {
		err = c.topology.validatePhase(c.timestampHighWater)
	}
	if err == nil && c.topology != nil {
		err = c.topology.validateBackup(c.timestampHighWater)
	}
	return err
}

func (c *Machine) Applied() (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applied, nil
}

// BatchEntry is one committed Raft command passed to ApplyBatch.
type BatchEntry struct {
	Index uint64
	Data  []byte
}

func (c *Machine) Apply(index uint64, data []byte) ([]byte, error) {
	outcomes, err := c.ApplyBatch([]BatchEntry{{Index: index, Data: data}})
	if err != nil {
		return nil, err
	}
	return outcomes[0], nil
}

func (c *Machine) ApplyBatch(entries []BatchEntry) ([][]byte, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	outcomes := make([][]byte, len(entries))
	workApplied := c.applied
	workValue := c.timestampHighWater
	workCommand := c.command
	workOutcome := c.outcome
	workTopology := c.topology
	advanced := false

	for i, entry := range entries {
		index, data := entry.Index, entry.Data
		var command byte
		if len(data) > 0 {
			command = data[0]
		}
		if index < workApplied || (index == workApplied && command != workCommand) {
			return nil, fmt.Errorf("catalog command at index %d conflicts with applied index %d", index, workApplied)
		}
		if index == workApplied {
			outcomes[i] = bytes.Clone(workOutcome)
			continue
		}
		nextValue := workValue
		nextTopology := workTopology
		var outcome []byte
		switch command {
		case 0, BarrierCommand, AllocateCommand, AllocateOnePhaseCommand:
			if (command == 0 && len(data) != 0) || (command != 0 && len(data) != 1) {
				return nil, errors.New("invalid catalog timestamp command")
			}
			switch command {
			case AllocateCommand:
				if nextValue != math.MaxUint64 {
					// Reserve the final value as the durable exhausted outcome.
					nextValue++
				}
				if nextValue != math.MaxUint64 {
					outcome = binary.BigEndian.AppendUint64(nil, nextValue)
				}
			case AllocateOnePhaseCommand:
				// A reservation either consumes both available values or neither.
				if nextValue <= math.MaxUint64-3 {
					nextValue += 2
					outcome = binary.BigEndian.AppendUint64(nil, nextValue-1)
					outcome = binary.BigEndian.AppendUint64(outcome, nextValue)
				}
			}
		case ReserveTimestampsCommand:
			if len(data) != 9 && len(data) != 17 {
				return nil, errors.New("invalid catalog reservation command")
			}
			count := binary.BigEndian.Uint64(data[1:])
			var minAfter uint64
			if len(data) == 17 {
				minAfter = binary.BigEndian.Uint64(data[9:])
				if minAfter == 0 {
					return nil, errors.New("invalid catalog reservation floor")
				}
			}
			if count == 0 || count > MaxTimestampWindow {
				return nil, errors.New("invalid catalog reservation size")
			}
			base := max(nextValue, minAfter)
			if base > math.MaxUint64-1-count {
				outcome = []byte{0}
			} else {
				first := base + 1
				nextValue = base + count
				outcome = binary.BigEndian.AppendUint64(nil, first)
				outcome = binary.BigEndian.AppendUint64(outcome, nextValue)
			}
		case submitCommand, reconcileCommand, protocolCommand:
			var err error
			nextTopology, outcome, err = applyTopologyFrom(workTopology, command, data[1:])
			if err != nil {
				return nil, err
			}
		case phaseCommand:
			if workTopology == nil {
				return nil, errors.New("catalog topology is uninitialized")
			}
			var request PhaseRequest
			if err := json.Unmarshal(data[1:], &request); err != nil {
				return nil, err
			}
			next, floor, err := workTopology.advancePhase(request, nextValue)
			nextTopology = next
			outcome, err = controlOutcome(floor, err)
			if err != nil {
				return nil, err
			}
		case automaticCommand:
			if workTopology == nil {
				return nil, errors.New("catalog topology is uninitialized")
			}
			var input AutomaticCommandInput
			if err := json.Unmarshal(data[1:], &input); err != nil {
				return nil, err
			}
			next, result, err := workTopology.applyAutomatic(input)
			nextTopology = next
			outcome, err = controlOutcome(result, err)
			if err != nil {
				return nil, err
			}
		case backupCommand:
			if workTopology == nil {
				return nil, errors.New("catalog topology is uninitialized")
			}
			var input backupCommandInput
			if err := json.Unmarshal(data[1:], &input); err != nil {
				return nil, err
			}
			var err error
			nextTopology, nextValue, outcome, err = workTopology.applyBackup(input, nextValue)
			if err != nil {
				return nil, err
			}
		default:
			return nil, errors.New("unsupported catalog command")
		}
		workApplied = index
		workValue = nextValue
		workCommand = command
		workOutcome = outcome
		workTopology = nextTopology
		outcomes[i] = bytes.Clone(outcome)
		advanced = true
	}

	if advanced {
		if err := c.persist(workApplied, workValue, workCommand, workOutcome, workTopology, false); err != nil {
			return nil, err
		}
	}
	return outcomes, nil
}

func Timestamp(result []byte) (uint64, error) {
	if len(result) != 8 {
		return 0, ErrExhausted
	}
	return binary.BigEndian.Uint64(result), nil
}

func OnePhaseTimestamps(result []byte) (start, commit uint64, err error) {
	if len(result) != 16 {
		return 0, 0, ErrExhausted
	}
	return binary.BigEndian.Uint64(result[:8]), binary.BigEndian.Uint64(result[8:]), nil
}

func (c *Machine) Snapshot(index uint64) ([]byte, error) {
	return c.snapshot(index, MaxSnapshotBytes)
}

func (c *Machine) snapshot(index uint64, limit int) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if index < c.applied {
		return nil, fmt.Errorf("catalog snapshot index %d precedes state index %d", index, c.applied)
	}
	if index != c.applied {
		return nil, fmt.Errorf("catalog snapshot index %d differs from state index %d", index, c.applied)
	}
	raw := append(bytes.Clone(format), encodeState(index, c.timestampHighWater, c.command)...)
	if len(raw)+4+len(c.outcome) > limit {
		return nil, checkpoint.ErrSize
	}
	raw = appendField(raw, c.outcome)
	for row, err := range c.db.ScanRange(context.Background(), topologyPrefix, []byte{topologyPrefix[0] + 1}) {
		if err != nil {
			return nil, err
		}
		if len(raw)+8+len(row.Key)+len(row.Value) > limit {
			return nil, checkpoint.ErrSize
		}
		raw = appendField(appendField(raw, row.Key), row.Value)
	}
	return raw, nil
}

func (c *Machine) Restore(index uint64, data []byte) error {
	if !bytes.HasPrefix(data, format) {
		return errors.New("unsupported catalog snapshot format")
	}
	raw := data[len(format):]
	if len(raw) < 17 {
		return errors.New("incomplete catalog snapshot")
	}
	applied, value, command, err := decodeState(raw[:17])
	if err != nil || applied != index {
		return errors.New("catalog snapshot does not match its index")
	}
	outcome, raw, err := readField(raw[17:])
	if err != nil {
		return err
	}
	var rows []catalogRow
	for len(raw) > 0 {
		key, tail, err := readField(raw)
		if err != nil {
			return err
		}
		data, tail, err := readField(tail)
		if err != nil {
			return err
		}
		rows = append(rows, catalogRow{key: key, value: data})
		raw = tail
	}
	topology, err := readTopology(rows)
	if err != nil {
		return err
	}
	if topology != nil {
		if err := topology.validatePhase(value); err != nil {
			return err
		}
		if err := topology.validateBackup(value); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if index < c.applied || value < c.timestampHighWater {
		return errors.New("catalog snapshot would regress state")
	}
	if c.topology != nil && (topology == nil || !bytes.Equal(topology.incarnation, c.topology.incarnation)) {
		return errors.New("catalog snapshot belongs to another incarnation")
	}
	if c.topology != nil && c.topology.phase != nil &&
		(topology.phase == nil || topology.phase.Through < c.topology.phase.Through ||
			topology.phase.Certified < c.topology.phase.Certified) {
		return errors.New("catalog snapshot would regress transaction admission")
	}
	if c.topology != nil && c.topology.automatic != nil &&
		(topology.automatic == nil || topology.automatic.Revision < c.topology.automatic.Revision) {
		return errors.New("catalog snapshot would regress automatic topology policy")
	}
	if c.topology != nil && topology.activeProtocolVersion() < c.topology.activeProtocolVersion() {
		return fmt.Errorf("%w: catalog snapshot would regress cluster protocol version", ErrProtocolDowngrade)
	}
	return c.persist(index, value, command, outcome, topology, true)
}

func (c *Machine) persist(index, value uint64, command byte, outcome []byte, next *topology, replacing bool) error {
	batch := &tarp.WriteBatch{}
	batch.Put(stateKey, encodeState(index, value, command))
	if len(outcome) != 0 {
		batch.Put(outcomeKey, outcome)
	} else if len(c.outcome) != 0 {
		batch.Delete(outcomeKey)
	}
	previous := c.topology
	if replacing {
		for row, err := range c.db.ScanRange(context.Background(), topologyPrefix, []byte{topologyPrefix[0] + 1}) {
			if err != nil {
				return err
			}
			batch.Delete(row.Key)
		}
		previous = nil
	}
	if next != previous {
		rows, err := topologyRows(next, previous)
		if err != nil {
			return err
		}
		if err := applyRows(c.dbMetrics, c.db, rows, batch); err != nil {
			return err
		}
	} else if err := c.dbMetrics.Apply(c.db, batch); err != nil {
		return err
	}
	c.applied, c.timestampHighWater, c.command = index, value, command
	c.outcome, c.topology = bytes.Clone(outcome), next
	return nil
}

func encodeState(index, value uint64, command byte) []byte {
	data := binary.BigEndian.AppendUint64(nil, index)
	data = binary.BigEndian.AppendUint64(data, value)
	return append(data, command)
}

func decodeState(data []byte) (uint64, uint64, byte, error) {
	if len(data) != 17 || data[16] > maxCatalogCommand {
		return 0, 0, 0, errors.New("invalid catalog state encoding")
	}
	return binary.BigEndian.Uint64(data[:8]), binary.BigEndian.Uint64(data[8:16]), data[16], nil
}

func appendField(raw, value []byte) []byte {
	return append(binary.BigEndian.AppendUint32(raw, uint32(len(value))), value...)
}

func readField(raw []byte) (value, rest []byte, err error) {
	if len(raw) < 4 {
		return nil, nil, errors.New("truncated catalog snapshot")
	}
	size := int(binary.BigEndian.Uint32(raw))
	if size > len(raw)-4 {
		return nil, nil, errors.New("truncated catalog snapshot field")
	}
	return raw[4 : 4+size], raw[4+size:], nil
}

func applyTopologyFrom(base *topology, command byte, data []byte) (*topology, []byte, error) {
	if base == nil {
		return nil, nil, errors.New("catalog topology is uninitialized")
	}
	t := base.edit()
	var response proto.Message
	var logicErr error
	switch command {
	case submitCommand:
		request := new(cluster.SubmitTopologyChangeRequest)
		if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, request); err != nil {
			return nil, nil, err
		}
		response, logicErr = t.submit(request)
		if logicErr == nil && t.automatic != nil {
			key, _ := t.changeKey(request.Id)
			if base.operations[key] == nil {
				logicErr = t.checkAutomaticBytes(false)
			}
		}
	case reconcileCommand:
		request := new(cluster.ReconcileStoreRequest)
		if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, request); err != nil {
			return nil, nil, err
		}
		response, logicErr = t.reconcile(request)
	case protocolCommand:
		request := new(cluster.UpgradeClusterProtocolRequest)
		if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, request); err != nil {
			return nil, nil, err
		}
		response, logicErr = t.upgradeProtocol(request)
	}
	outcome, err := topologyOutcome(response, logicErr)
	if logicErr != nil {
		t = base
	}
	return t, outcome, err
}

func (c *Machine) Close() error {
	return c.dbMetrics.Close(c.db)
}

func (c *Machine) Bootstrapped() (bool, error) {
	_, err := c.db.Get(readyKey)
	if errors.Is(err, tarp.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (c *Machine) MarkBootstrapped() error {
	return c.db.Put(readyKey, []byte{1})
}
