package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"

	"github.com/anaregdesign/hitch/pb/contract"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

// Routing and split boundaries always use the original ordering key.
// Neither a private address nor its history can collide with a public key.
const (
	topicFamily       byte = 'm'
	outboxFamily      byte = 'n'
	reservedFamily    byte = 'o'
	priorTopicFamily  byte = 's'
	priorOutboxFamily byte = 't'
	maxPendingOutbox       = 64 << 20
)

type outboxUsage struct {
	ready bool
	bytes int
}

func (m *Machine) ConfigureMessaging(p *messaging.Policy) { m.policy = p }

// A batch can coalesce several source updates. Partition transitions are
// single-entry barriers. Rejected staging never reaches publishState.
type messageNotice struct {
	index     uint64
	partition *cluster.TopicPartitionState
}

// ObserveMessages is installed before consensus starts. The callback
// borrows the published state only for this call. It must not retain it,
// block or reenter the machine. Nil partition means Outbox work.
func (m *Machine) ObserveMessages(notify func(*cluster.TopicPartitionState)) {
	m.messageApplied = notify
}

func (m *Machine) measureOutbox(next *state) error {
	if next.outbox.ready {
		return nil
	}
	snap, err := m.persistedSnapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	var amount int
	for _, f := range []byte{outboxFamily, reservedFamily} {
		for item, err := range snap.ScanRange(context.Background(), splitSeedBound(f, f, m.bounds.Start), splitSeedBound(f, f+1, m.bounds.End)) {
			if err != nil {
				return err
			}
			if f == reservedFamily {
				if len(item.Value) != 16 {
					return errCorrupt
				}
				amount += int(binary.BigEndian.Uint64(item.Value))
			} else {
				amount += len(item.Key) + len(item.Value)
			}
		}
	}
	next.outbox = outboxUsage{ready: true, bytes: amount}
	return nil
}

func messageError(err error) error {
	switch {
	case errors.Is(err, messaging.ErrFull):
		return ErrTooLarge
	case errors.Is(err, messaging.ErrDenied), errors.Is(err, messaging.ErrInvalid):
		return ErrInvalid
	default:
		return err
	}
}

// Store a before-image keyed by the replacing commit. This lets an online
// backup recover an expired Topic prefix or a retired source at its own cut.
func writePrivate(batch txnWrites, ks string, key []byte, family byte, old, value []byte, ts uint64) error {
	if len(old) > 0 {
		if len(old) < 9 || binary.BigEndian.Uint64(old) >= ts {
			return errCorrupt
		}
		h := priorTopicFamily
		if family == outboxFamily {
			h = priorOutboxFamily
		}
		batch.Put(keyedTimestamp(h, ks, key, ts), old)
	}
	addr := addressKey(family, ks, key)
	if len(value) == 0 {
		batch.Delete(addr)
	} else {
		batch.Put(addr, append(binary.BigEndian.AppendUint64(nil, ts), value...))
	}
	return nil
}

func decodeQueue(raw []byte) (*cluster.MessageQueue, error) {
	q := new(cluster.MessageQueue)
	if len(raw) > 0 && (len(raw) < 9 || proto.Unmarshal(raw[8:], q) != nil || len(q.Events) == 0) {
		return nil, errCorrupt
	}
	return q, nil
}

// Every point intent reserves the only writer for this logical key. Relay
// retirement waits behind it, so the exact queue used by admission cannot
// grow before resolution. Size the reservation with a maximal commit varint.
func (m *Machine) enqueue(batch txnWrites, next *state, view mvccReader, txn *cluster.TxnRef, mu *kv.Mutation, explicit []*kv.Publication, current version, commit uint64, prepared *messageReservation, work *int) error {
	if mu == nil || m.policy == nil && len(explicit) == 0 && len(mu.Publications) == 0 {
		return nil
	}
	ts := commit
	if commit == 0 {
		ts = math.MaxUint64
	}
	admitted := next.replayTime
	if prepared != nil {
		admitted = prepared.admitted
	}
	events, err := m.policy.Project(txn, mu, explicit, current.timestamp != 0 && !current.deleted, ts, admitted)
	if err != nil {
		return messageError(err)
	}
	if len(events) == 0 {
		return nil
	}
	if err := m.measureOutbox(next); err != nil {
		return err
	}
	key := addressKey(outboxFamily, txn.Keyspace, mu.Key)
	raw, err := lookup(context.Background(), view, key)
	if err != nil {
		return err
	}
	q, err := decodeQueue(raw)
	if err != nil {
		return err
	}
	q.PolicyDigest = m.policy.Fingerprint()
	q.Events = append(q.Events, events...)
	size := proto.Size(q)
	charge := size + 8 - len(raw)
	if len(raw) == 0 {
		charge += len(key)
	}
	if size > messaging.MaxQueueBytes || (prepared == nil && next.outbox.bytes+charge > maxPendingOutbox) {
		return ErrTooLarge
	}
	if prepared != nil && charge > prepared.charge {
		return errCorrupt
	}
	if work != nil {
		*work += size + len(raw) + 2*len(key) + 64
		if *work > messaging.MaxQueueBytes {
			return ErrTooLarge
		}
	}
	next.outbox.bytes += charge
	if commit == 0 {
		reservation := binary.BigEndian.AppendUint64(nil, uint64(charge))
		batch.Put(addressKey(reservedFamily, txn.Keyspace, mu.Key), binary.BigEndian.AppendUint64(reservation, admitted))
		return nil
	}
	data, err := deterministic.Marshal(q)
	if err != nil {
		return err
	}
	if err := writePrivate(batch, txn.Keyspace, mu.Key, outboxFamily, raw, data, commit); err != nil {
		return err
	}
	next.messages = messageNotice{index: next.applied}
	next.mutations++ // Private before-images also schedule history reclamation.
	next.lastCommit = max(next.lastCommit, commit)
	return nil
}

type messageReservation struct {
	charge   int
	admitted uint64
}

func (m *Machine) releaseReservation(batch txnWrites, next *state, view mvccReader, txn *cluster.TxnRef, key []byte) (messageReservation, error) {
	var reservation messageReservation
	if m.policy == nil {
		return reservation, nil
	}
	addr := addressKey(reservedFamily, txn.Keyspace, key)
	raw, err := lookup(context.Background(), view, addr)
	if err != nil || len(raw) == 0 {
		return reservation, err
	}
	if len(raw) != 16 {
		return reservation, errCorrupt
	}
	if err := m.measureOutbox(next); err != nil {
		return reservation, err
	}
	reservation.charge = int(binary.BigEndian.Uint64(raw))
	reservation.admitted = binary.BigEndian.Uint64(raw[8:])
	next.outbox.bytes -= reservation.charge
	if reservation.charge <= 0 || next.outbox.bytes < 0 {
		return reservation, errCorrupt
	}
	batch.Delete(addr)
	return reservation, nil
}

func MessageCommand(c *cluster.MessageCommand) ([]byte, error) {
	if c.GetCommitTs() == 0 || len(c.GetExpectedDigest()) != 32 {
		return nil, ErrInvalid
	}
	return command(messageUpdate, nil, c)
}

func (m *Machine) applyMessage(batch *tarp.WriteBatch, next *state, payload []byte) error {
	c := new(cluster.MessageCommand)
	if err := unmarshalCommand(payload, c); err != nil {
		return err
	}
	if err := m.checkActiveTarget(c.Target); err != nil {
		return err
	}
	if err := m.owns(c.Keyspace, c.Key); err != nil {
		return err
	}
	if c.CommitTs <= max(next.lastCommit, next.readFence, next.phaseFloor) {
		return ErrTxnConflict
	}
	f := outboxFamily
	if c.GetTopic() != nil {
		f = topicFamily
	} else if len(c.GetRetireEventId()) != 32 {
		return ErrInvalid
	}
	key := addressKey(f, c.Keyspace, c.Key)
	ctx := context.Background()
	view, err := m.persistedSnapshot()
	if err != nil {
		return err
	}
	defer view.Close()
	raw, err := lookup(ctx, view, key)
	if err != nil {
		return err
	}
	if f == topicFamily && !bytes.Equal(messaging.Digest(raw), c.ExpectedDigest) {
		return ErrTxnConflict
	}
	var data []byte
	if f == topicFamily {
		topic := c.GetTopic()
		if topic.Topic.GetKeyspace() != c.Keyspace || !bytes.Equal(c.Key, contract.TopicAnchor(topic.Topic)) {
			return ErrInvalid
		}
		data, err = deterministic.Marshal(topic)
		if len(data) > messaging.MaxStateBytes {
			return ErrTooLarge
		}
		next.messages = messageNotice{index: next.applied, partition: topic}
	} else {
		lock, e := loadIntent(ctx, view, c.Keyspace, c.Key)
		if e != nil {
			return e
		}
		if lock != nil {
			return ErrTxnConflict
		}
		q, e := decodeQueue(raw)
		if e != nil {
			return e
		}
		if len(q.Events) == 0 || !bytes.Equal(q.Events[0].EventId, c.GetRetireEventId()) {
			return ErrTxnConflict
		}
		// Only the exact confirmed head is retired. Concurrent appends
		// to the tail must neither invalidate its receipt nor be lost.
		digest, e := messaging.Fingerprint(q.Events[0])
		if e != nil || !bytes.Equal(digest, c.ExpectedDigest) {
			return ErrTxnConflict
		}
		q.Events = q.Events[1:]
		if len(q.Events) == 0 {
			q.PolicyDigest = nil
		}
		data, err = deterministic.Marshal(q)
		if err := m.measureOutbox(next); err != nil {
			return err
		}
		next.outbox.bytes -= len(key) + len(raw)
		if len(data) > 0 {
			next.outbox.bytes += len(key) + 8 + len(data)
		}
		if next.outbox.bytes < 0 {
			return errCorrupt
		}
	}
	if err != nil {
		return err
	}
	next.mutations++
	next.lastCommit = c.CommitTs
	return writePrivate(batch, c.Keyspace, c.Key, f, raw, data, c.CommitTs)
}

// MessageSnapshot runs after a quorum read barrier. Topic transitions
// CAS the entire record, including the private commit timestamp. Outbox
// retirement instead compares the immutable head via QueueSnapshot.
func (m *Machine) MessageSnapshot(ctx context.Context, target *cluster.ShardTarget, ks string, key []byte, topic bool) ([]byte, []byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.db == nil {
		return nil, nil, tarp.ErrClosed
	}
	if err := m.checkActiveTarget(target); err != nil {
		return nil, nil, err
	}
	if err := m.owns(ks, key); err != nil {
		return nil, nil, err
	}
	v, err := m.appliedView()
	if err != nil {
		return nil, nil, err
	}
	defer v.base.Close()
	f := outboxFamily
	if topic {
		f = topicFamily
	}
	raw, err := lookup(ctx, v, addressKey(f, ks, key))
	if err != nil {
		return nil, nil, err
	}
	var d []byte
	if topic {
		d = messaging.Digest(raw)
	}
	if len(raw) == 0 {
		return nil, d, nil
	}
	if len(raw) < 9 {
		return nil, nil, errCorrupt
	}
	return raw[8:], d, nil
}

func (m *Machine) QueueSnapshot(ctx context.Context, target *cluster.ShardTarget, ks string, key []byte) (*cluster.MessageQueue, []byte, error) {
	raw, _, err := m.MessageSnapshot(ctx, target, ks, key, false)
	if err != nil {
		return nil, nil, err
	}
	q := new(cluster.MessageQueue)
	if len(raw) == 0 {
		return q, nil, nil
	}
	if proto.Unmarshal(raw, q) != nil || len(q.Events) == 0 || !bytes.Equal(q.PolicyDigest, m.policy.Fingerprint()) {
		return nil, nil, errCorrupt
	}
	digest, err := messaging.Fingerprint(q.Events[0])
	return q, digest, err
}

func (m *Machine) PendingKeys(ctx context.Context, target *cluster.ShardTarget, after []byte) ([][]byte, error) {
	m.mu.Lock()
	if m.db == nil {
		m.mu.Unlock()
		return nil, tarp.ErrClosed
	}
	if err := m.checkActiveTarget(target); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	if !m.state.outbox.ready {
		next := m.state
		if err := m.measureOutbox(&next); err != nil {
			m.mu.Unlock()
			return nil, err
		}
		m.readMu.Lock()
		m.state.outbox = next.outbox
		m.readMu.Unlock()
	}
	// A wakeup may precede Tarp persistence. Merge pending work keys with
	// the pinned base, then revalidate each head through its quorum owner.
	snap, err := m.appliedView()
	bounds := m.bounds
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	defer snap.base.Close()
	lo, hi := splitSeedBound(outboxFamily, outboxFamily, bounds.Start), splitSeedBound(outboxFamily, outboxFamily+1, bounds.End)
	if len(after) > 0 && Contains(bounds, after) {
		lo = append([]byte{outboxFamily}, after...)
		lo = append(lo, 0)
	}
	var keys [][]byte
	for key, e := range snap.recoveryKeys(ctx, lo, hi) {
		if e != nil {
			return nil, e
		}
		keys = append(keys, bytes.Clone(key[1:]))
		if len(keys) == 32 {
			break
		}
	}
	return keys, ctx.Err()
}
