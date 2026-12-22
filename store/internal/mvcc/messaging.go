package mvcc

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"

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

func (m *Machine) ConfigureMessaging(p *messaging.Policy) error {
	m.policy = p.Fork()
	return m.policy.Install(m.registry)
}

// A batch can coalesce several source updates. Partition transitions are
// isolated in their own asynchronous frames. Rejected staging never
// reaches publishState.
type messageNotice struct {
	index     uint64
	partition *cluster.TopicPartitionState
	outbox    bool
}

// ObserveMessages is installed before consensus starts. The callback
// borrows the published positions and History length (no event payloads)
// only for this call. It must not retain or mutate the notice,
// block or reenter the machine. Nil partition means Outbox work.
func (m *Machine) ObserveMessages(notify func(*cluster.TopicPartitionState)) {
	m.messageApplied = notify
}

func (m *Machine) measureOutbox(next *state) error {
	if next.outbox.ready {
		return nil
	}
	// Every change to a queue or reservation first establishes this
	// counter. A cold counter therefore has no pending changes to n/o.
	// Reopen, restore and ownership changes fence persistence before
	// resetting it. Do not wait for unrelated Topic or KV frames.
	snap, err := m.db.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	var amount int
	fingerprint := m.policy.Fingerprint()
	for _, f := range []byte{outboxFamily, reservedFamily} {
		for item, err := range snap.ScanRange(context.Background(), splitSeedBound(f, f, m.bounds.Start), splitSeedBound(f, f+1, m.bounds.End)) {
			if err != nil {
				return err
			}
			if f == reservedFamily {
				if len(item.Value) != 16 {
					return errCorrupt
				}
				charge := binary.BigEndian.Uint64(item.Value)
				if charge == 0 || charge > maxPendingOutbox {
					return errCorrupt
				}
				amount += int(charge)
			} else {
				h, err := parseHead(item.Value, false)
				ks, key, ok := SplitPhysicalPosition(item.Key[1:])
				if err != nil || !ok || !bytes.Equal(h.data, fingerprint) {
					return errCorrupt
				}
				amount += h.charge(ks, key)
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

type messageWork struct {
	admitted uint64
	bytes    int
}

// Every point intent reserves the only writer for this logical key. Relay
// retirement waits behind it, so the exact queue used by admission cannot
// grow before resolution. Size the reservation with a maximal commit varint.
func (m *Machine) enqueue(batch txnWrites, next *state, view mvccReader, txn *cluster.TxnRef, mu *kv.Mutation, explicit []*kv.Publication, current version, commit uint64, prepared *messageReservation, work *messageWork) error {
	if mu == nil || m.policy == nil && len(explicit) == 0 && len(mu.Publications) == 0 {
		return nil
	}
	ts := commit
	if commit == 0 {
		ts = math.MaxUint64
	}
	var admitted uint64
	if prepared != nil {
		admitted = prepared.admitted
	} else {
		admitted = work.admitted
	}
	events, err := m.policy.Project(txn, mu, explicit, current.timestamp != 0 && !current.deleted, ts, admitted)
	if err != nil {
		return messageError(err)
	}
	if prepared == nil {
		for _, e := range events {
			if err := m.policy.Admit(txn.Keyspace, e.Publication); err != nil {
				return ErrTxnConflict
			}
		}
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
	h, err := parseHead(raw, false)
	if err != nil {
		return err
	}
	previous := h.charge(txn.Keyspace, mu.Key)
	if len(raw) == 0 {
		h.generation = ts
		h.data = m.policy.Fingerprint()
		h.topicID = events[0].Publication.TopicId
		h.sourceMillis = events[0].SourceUnixMillis
	} else if !bytes.Equal(h.data, m.policy.Fingerprint()) {
		return errCorrupt
	}
	if math.MaxUint64-h.next < uint64(len(events)) {
		return ErrTooLarge
	}
	start := h.next
	h.revision = ts
	h.next += uint64(len(events))
	for _, e := range events {
		h.eventBytes += uint32(fieldBytes(proto.Size(e)))
		if h.queueBytes() > messaging.MaxQueueBytes {
			return ErrTooLarge
		}
	}
	charge := h.charge(txn.Keyspace, mu.Key) - previous
	if prepared == nil && next.outbox.bytes+charge > maxPendingOutbox {
		return ErrTooLarge
	}
	if prepared != nil && charge > prepared.charge {
		return errCorrupt
	}
	if work != nil {
		// Reserve work for new rows plus the metadata replacement. Never
		// charge the backlog a second time just because a key is hot.
		work.bytes += charge + 48*len(events) + 48
		if len(raw) > 0 {
			work.bytes += len(key) + 2*len(raw) + len(orderedKey(priorOutboxFamily, txn.Keyspace, mu.Key)) + 8 + historyHeader + 48
		}
		if work.bytes > messaging.MaxQueueBytes {
			return ErrTooLarge
		}
	}
	next.outbox.bytes += charge
	if commit == 0 {
		reservation := binary.BigEndian.AppendUint64(nil, uint64(charge))
		batch.Put(addressKey(reservedFamily, txn.Keyspace, mu.Key), binary.BigEndian.AppendUint64(reservation, admitted))
		return nil
	}
	prefix := h.eventPrefix(txn.Keyspace, mu.Key)
	for i, e := range events {
		data, err := deterministic.Marshal(e)
		if err != nil {
			return err
		}
		batch.Put(binary.BigEndian.AppendUint64(prefix, start+uint64(i)), data)
	}
	if err := (messageHistory{head: raw}).replace(batch, txn.Keyspace, mu.Key, outboxFamily, h); err != nil {
		return err
	}
	next.messages = messageNotice{index: next.applied, outbox: true}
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
	if c.GetCommitTs() == 0 || c.GetTopic() != nil && len(c.ExpectedDigest) != 32 ||
		c.GetTopic() == nil && (c.GetRetire() == nil || len(c.Key) != 0 || len(c.ExpectedDigest) != 0) {
		return nil, ErrInvalid
	}
	return command(messageUpdate, nil, c)
}

func (m *Machine) applyMessage(batch *tarp.WriteBatch, next *state, payload []byte) error {
	snap, err := m.persistedSnapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	return m.applyMessageWithView(batch, next, snapshotReader{snap}, payload)
}

func (m *Machine) applyMessageWithView(batch txnWrites, next *state, view mvccReader, payload []byte) error {
	c := new(cluster.MessageCommand)
	if err := unmarshalCommand(payload, c); err != nil {
		return err
	}
	if err := m.checkActiveTarget(c.Target); err != nil {
		return err
	}
	if c.CommitTs <= next.phaseFloor {
		return ErrTxnConflict
	}
	if (c.EffectAck == nil) != (c.EffectPrincipal == "") || c.EffectAck != nil && c.GetTopic() == nil {
		return ErrInvalid
	}
	if c.GetTopic() != nil {
		if err := m.owns(c.Keyspace, c.Key); err != nil {
			return err
		}
		if c.CommitTs <= max(next.lastCommit, next.readFence) {
			return ErrTxnConflict
		}
		if err := m.updateTopic(batch, next, view, c); err != nil {
			return err
		}
	} else if err := m.retirePrefixes(batch, next, view, c); err != nil {
		return err
	}
	next.mutations++
	next.lastCommit = c.CommitTs
	return nil
}

type retirement struct {
	head     messageHead
	prior    messageHistory
	released int
}

// A receipt may be a replay from a different lane than its neighbors.
// Validate every source CAS in one view before staging any change. Keep
// only the new heads and their before-images between checks.
func (m *Machine) retirePrefixes(batch txnWrites, next *state, v mvccReader, c *cluster.MessageCommand) error {
	prefixes := c.GetRetire().GetPrefixes()
	if len(prefixes) == 0 || len(prefixes) > messaging.MaxTransferKeys || len(c.Key) != 0 ||
		len(c.ExpectedDigest) != 0 || c.Oldest != 0 || len(c.ForgetLanes) != 0 {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(prefixes))
	var count uint32
	for _, p := range prefixes {
		if p.GetGeneration() == 0 || p.Count == 0 || p.Count > messaging.MaxTransferEvents-count ||
			len(p.Digest) != 32 || seen[string(p.Key)] {
			return ErrInvalid
		}
		if err := m.owns(c.Keyspace, p.Key); err != nil {
			return err
		}
		count += p.Count
		seen[string(p.Key)] = true
	}
	changes := make([]retirement, len(prefixes))
	floor := max(next.lastCommit, next.readFence)
	var released int
	for i, p := range prefixes {
		if err := m.checkRetirement(v, c.Keyspace, p, &changes[i]); err != nil {
			return err
		}
		released += changes[i].released
		floor = max(floor, changes[i].head.revision)
	}
	// Only a valid, unlocked batch can retry with a fresh timestamp
	// without another trip to the destination.
	if c.CommitTs <= floor {
		return ErrStaleMessageTimestamp
	}
	if err := m.measureOutbox(next); err != nil {
		return err
	}
	if released > next.outbox.bytes {
		return errCorrupt
	}
	for i, change := range changes {
		change.head.revision = c.CommitTs
		if err := change.prior.replace(batch, c.Keyspace, prefixes[i].Key, outboxFamily, change.head); err != nil {
			return err
		}
	}
	next.outbox.bytes -= released
	return nil
}

func (m *Machine) checkRetirement(v mvccReader, ks string, p *cluster.PrefixReceipt, change *retirement) error {
	ctx := context.Background()
	lock, err := loadIntent(ctx, v, ks, p.Key)
	if err != nil {
		return err
	}
	if lock != nil {
		return ErrTxnConflict
	}
	raw, err := lookup(ctx, v, addressKey(outboxFamily, ks, p.Key))
	if err != nil {
		return err
	}
	h, err := parseHead(raw, false)
	if err != nil {
		return err
	}
	if p.Generation != h.generation || p.First != h.first || uint64(p.Count) > h.next-h.first {
		return ErrTxnConflict
	}
	if !bytes.Equal(h.data, m.policy.Fingerprint()) {
		return errCorrupt
	}
	// Verify exactly the accepted prefix. A concurrent append may have
	// extended the tail. Read one more row for the next scheduling hint.
	end := h.first + uint64(p.Count)
	readEnd := end
	if end < h.next {
		readEnd++
	}
	q, err := h.queue(ctx, v, ks, p.Key, readEnd)
	if err != nil {
		return err
	}
	retired := q.Events[:p.Count]
	digest, err := messaging.PrefixDigest(retired)
	if err != nil || !bytes.Equal(digest, p.Digest) {
		return ErrTxnConflict
	}
	r := messageHistory{head: raw, events: p.Count}
	for _, e := range retired {
		r.payload += uint32(fieldBytes(proto.Size(e)))
	}
	if r.payload > h.eventBytes {
		return errCorrupt
	}
	old := h.charge(ks, p.Key)
	h.first, h.eventBytes = end, h.eventBytes-r.payload
	if end < h.next {
		e := q.Events[p.Count]
		h.topicID, h.sourceMillis = e.Publication.TopicId, e.SourceUnixMillis
	}
	change.head, change.prior, change.released = h, r, old-h.charge(ks, p.Key)
	return nil
}

// Pin a single applied view across metadata and referenced rows. Release
// writer admission before assembling a potentially large logical record.
func (m *Machine) messageView(target *cluster.ShardTarget, ks string, key []byte) (*batchOverlayView, error) {
	m.readMu.Lock()
	defer m.readMu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if err := m.checkActiveTarget(target); err != nil {
		return nil, err
	}
	if err := m.owns(ks, key); err != nil {
		return nil, err
	}
	return m.appliedView()
}

// MessageReceipt reads the compact anchor and lane table before remote verification.
// The caller rechecks the receipt against a fresh full view before proposing.
func (m *Machine) MessageReceipt(ctx context.Context, target *cluster.ShardTarget, ks string, key []byte) (*cluster.TopicPartitionState, error) {
	v, err := m.messageView(target, ks, key)
	if err != nil {
		return nil, err
	}
	defer v.base.Close()
	raw, err := lookup(ctx, v, addressKey(topicFamily, ks, key))
	if err != nil {
		return nil, err
	}
	h, err := parseHead(raw, true)
	if err != nil {
		return nil, err
	}
	topic, err := h.topic(ctx, v, ks, key, true)
	if err != nil || h.revision != 0 && !bytes.Equal(topic.PolicyDigest, m.policy.Fingerprint()) {
		return nil, errCorrupt
	}
	return topic, nil
}

// Each Topic update replaces the compact head, including its revision.
// The digest protects every row reachable from that exact head.
func (m *Machine) MessageSnapshot(ctx context.Context, target *cluster.ShardTarget, ks string, key []byte, topic bool) ([]byte, []byte, error) {
	v, err := m.messageView(target, ks, key)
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
	h, err := parseHead(raw, topic)
	if err != nil {
		return nil, nil, err
	}
	var digest []byte
	if topic {
		digest = messaging.Digest(raw)
	}
	data, err := h.logical(ctx, v, ks, key)
	return data, digest, err
}

func (m *Machine) QueueSnapshot(ctx context.Context, target *cluster.ShardTarget, ks string, key []byte) (*cluster.MessageQueue, []byte, error) {
	v, err := m.messageView(target, ks, key)
	if err != nil {
		return nil, nil, err
	}
	defer v.base.Close()
	q, err := m.readQueue(ctx, v, ks, key, math.MaxUint32)
	if err != nil || len(q.Events) == 0 {
		return q, nil, err
	}
	digest, err := messaging.Fingerprint(q.Events[0])
	return q, digest, err
}

func (m *Machine) readQueue(ctx context.Context, v keyGetter, ks string, key []byte, count uint32) (*cluster.MessageQueue, error) {
	raw, err := lookup(ctx, v, addressKey(outboxFamily, ks, key))
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return new(cluster.MessageQueue), nil
	}
	h, err := parseHead(raw, false)
	if err != nil || h.generation == 0 || !bytes.Equal(h.data, m.policy.Fingerprint()) {
		return nil, errCorrupt
	}
	end := h.first + min(h.next-h.first, uint64(count))
	return h.queue(ctx, v, ks, key, end)
}

// Capture ownership together with the applied view. A metadata query may
// legitimately name a key that moved across a split. Never infer that
// its queue is empty from a missing local row.
func (m *Machine) prefixView(target *cluster.ShardTarget, ks string, entries []*cluster.PrefixRequest, owned []bool) (*batchOverlayView, error) {
	m.readMu.Lock()
	defer m.readMu.Unlock()
	if m.db == nil {
		return nil, tarp.ErrClosed
	}
	if err := m.checkActiveTarget(target); err != nil {
		return nil, err
	}
	var payloads, heads int
	for i, entry := range entries {
		if entry.GetCount() == 0 {
			heads++
		} else {
			payloads++
		}
		if heads > messaging.MaxReceipts || payloads > messaging.MaxTransferKeys || entry.GetCount() > messaging.MaxTransferEvents {
			return nil, ErrInvalid
		}
		err := m.owns(ks, entry.GetKey())
		if err != nil && !(entry.GetCount() == 0 && errors.Is(err, ErrWrongShard)) {
			return nil, err
		}
		owned[i] = err == nil
	}
	return m.appliedView()
}

// QueuePrefixes returns one applied cut in request order. Only metadata
// for a different owner produces nil. The scheduler requests a full limit
// per key, so stop before a prefix that would overflow the shared budget.
// Verification requests exact counts and must receive every entry.
func (m *Machine) QueuePrefixes(ctx context.Context, target *cluster.ShardTarget, ks string, entries []*cluster.PrefixRequest) ([]*cluster.MessageQueue, error) {
	var owned [messaging.MaxReceipts + messaging.MaxTransferKeys]bool
	if len(entries) == 0 || len(entries) > len(owned) {
		return nil, ErrInvalid
	}
	v, err := m.prefixView(target, ks, entries, owned[:])
	if err != nil {
		return nil, err
	}
	defer v.base.Close()
	queues := make([]*cluster.MessageQueue, len(entries))
	var count, size int
	for i, entry := range entries {
		if !owned[i] {
			continue
		}
		q, err := m.readQueue(ctx, v, ks, entry.Key, entry.Count)
		if err != nil {
			return nil, err
		}
		count += len(q.Events)
		for _, e := range q.Events {
			size += fieldBytes(proto.Size(e))
		}
		if count > messaging.MaxTransferEvents || size > messaging.MaxQueueBytes {
			queues = queues[:i]
			break
		}
		queues[i] = q
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return queues, nil
}

type PendingHead struct {
	Address          []byte
	TopicID          string
	SourceUnixMillis uint64
}

func (m *Machine) PendingHeads(ctx context.Context, target *cluster.ShardTarget, after []byte) ([]PendingHead, error) {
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
	hasIntents := m.state.intents != 0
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
	var keys []PendingHead
	fingerprint := m.policy.Fingerprint()
	for key, e := range snap.recoveryKeys(ctx, lo, hi) {
		if e != nil {
			return nil, e
		}
		// A reserved queue cannot retire and would stall other keys
		// transferred with it. Recheck on apply if an intent races us.
		if hasIntents {
			intent, err := lookup(ctx, snap, append([]byte{intentFamily}, key[1:]...))
			if err != nil {
				return nil, err
			}
			if intent != nil {
				continue
			}
		}
		raw, err := lookup(ctx, snap, key)
		if err != nil {
			return nil, err
		}
		h, err := parseHead(raw, false)
		if err != nil || h.revision == 0 || !bytes.Equal(h.data, fingerprint) {
			return nil, errCorrupt
		}
		keys = append(keys, PendingHead{Address: bytes.Clone(key[1:]), TopicID: h.topicID, SourceUnixMillis: h.sourceMillis})
		if len(keys) == messaging.MaxTransferKeys {
			break
		}
	}
	return keys, ctx.Err()
}
