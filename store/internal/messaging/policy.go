// Package messaging owns immutable Topic policy, the transaction projection
// and partition state transitions. Only replicated Store commands persist them.
package messaging

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// Bound the stable Group registration table separately from history.
	MaxDefinitionBytes = 1 << 20
	MaxRetentionBytes  = 64 << 20
	MaxGroupSlots      = MaxDefinitionBytes / 16
	MaxPayload         = 512 << 10
	MaxPublications    = 128
	MaxQueueBytes      = 1536 << 10
	MaxStateBytes      = 2<<20 - 65536
	changeOrdinal      = uint32(1 << 31)
)

var (
	ErrInvalid = errors.New("invalid messaging request")
	ErrDenied  = errors.New("messaging access denied")
	ErrFull    = errors.New("messaging capacity exceeded")
	ErrFenced  = errors.New("messaging authority changed")
	// ErrHeld is returned only during an opted-in open blocked by another live owner.
	ErrHeld = errors.New("messaging lease held")
)

type Topic struct {
	slotLimit       int
	routingRevision uint64
	policyDigest    []byte
	Keyspace        string              `json:"keyspace"`
	ID              string              `json:"id"`
	Partitions      uint32              `json:"partitions"`
	Publishers      []string            `json:"publishers"`
	Groups          map[string][]string `json:"groups"`
	RetentionBytes  int                 `json:"retention_bytes"`
	RetentionMillis int64               `json:"retention_millis"`
	RetainUntilAck  bool                `json:"retain_until_ack,omitempty"`
	ProtectedGroups []string            `json:"protected_groups,omitempty"`
	ChangeRange     *kv.KeyRange        `json:"cdc,omitempty"`
}
type Policy struct {
	live   atomic.Pointer[installed]
	topics []Topic
	digest []byte
}

func (t *Topic) slotCapacity() int {
	if t.slotLimit > 0 {
		return t.slotLimit
	}
	return MaxGroupSlots
}
func (t *Topic) DefinitionDigest() []byte { raw, _ := json.Marshal(t); return Digest(raw) }

func (t *Topic) Revision() uint64 { return max(1, t.routingRevision) }

func (t *Topic) validRetention() bool {
	if t.RetentionBytes < 1 || t.RetentionBytes > MaxRetentionBytes {
		return false
	}
	if t.RetainUntilAck {
		return t.RetentionMillis == 0 && len(t.ProtectedGroups) == 0
	}
	return t.RetentionMillis >= 1 && t.RetentionMillis <= 31536000000
}

func valid(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i, ch := range []byte(s) {
		if ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || i > 0 && strings.IndexByte("._/-", ch) >= 0 {
			continue
		}
		return false
	}
	return true
}

// Parse rejects unbounded retention, overlapping identities and implicit grants.
// Range endpoints use JSON's base64 encoding for byte strings.
func Parse(raw string) (*Policy, error) {
	if len(raw) == 0 || len(raw) > MaxDefinitionBytes+2 {
		return nil, ErrInvalid
	}
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	p := new(Policy)
	if err := d.Decode(&p.topics); err != nil {
		return nil, err
	}
	if d.Decode(new(any)) != io.EOF || p.topics == nil {
		return nil, ErrInvalid
	}
	for i, t := range p.topics {
		if !valid(t.ID) || !valid(t.Keyspace) || t.Partitions == 0 ||
			!t.validRetention() ||
			len(t.Groups) == 0 || len(t.Groups) > MaxGroupSlots || len(t.Publishers) == 0 && t.ChangeRange == nil ||
			len(t.ChangeRange.GetStart()) > 16384 || len(t.ChangeRange.GetEnd()) > 16384 ||
			len(t.ChangeRange.GetEnd()) > 0 && bytes.Compare(t.ChangeRange.Start, t.ChangeRange.End) >= 0 {
			return nil, fmt.Errorf("topic %d: %w", i, ErrInvalid)
		}
		for _, prior := range p.topics[:i] {
			if prior.ID == t.ID && prior.Keyspace == t.Keyspace {
				return nil, ErrInvalid
			}
		}
		for group, ids := range t.Groups {
			if !valid(group) || len(ids) == 0 || slices.Contains(ids, "") {
				return nil, ErrInvalid
			}
		}
		// Protection is a set. Its serialized order must not affect the
		// bootstrap digest, and a typo must not silently drop a pin.
		slices.Sort(t.ProtectedGroups)
		for j, name := range t.ProtectedGroups {
			if t.Groups[name] == nil || j > 0 && t.ProtectedGroups[j-1] == name {
				return nil, ErrInvalid
			}
		}
		if slices.Contains(t.Publishers, "") {
			return nil, ErrInvalid
		}
	}
	b, err := json.Marshal(p.topics)
	if err != nil {
		return nil, err
	}
	p.digest = Digest(b)
	for i := range p.topics {
		p.topics[i].policyDigest = p.digest
	}
	return p, nil
}

func (p *Policy) Fingerprint() []byte {
	if p == nil {
		return nil
	}
	return bytes.Clone(p.digest)
}
func (p *Policy) Topic(ks, id string) *Topic {
	if p != nil {
		if i := p.live.Load(); i != nil {
			if t, ok := i.byName[index(ks, id)]; ok {
				return t
			}
		}
	}
	return p.bootstrap(ks, id)
}
func (p *Policy) bootstrap(ks, id string) *Topic {
	if p != nil {
		for i, t := range p.topics {
			if t.Keyspace == ks && t.ID == id {
				return &p.topics[i]
			}
		}
	}
	return nil
}

func (t *Topic) bootstrapProtected(name string) bool {
	if t.RetainUntilAck {
		return t.Groups[name] != nil
	}
	_, ok := slices.BinarySearch(t.ProtectedGroups, name)
	return ok
}

// PolicyFor returns the effective read-only grant for a single partition.
// A tombstone shadows the bootstrap grant even after restart.
func (t *Topic) PolicyFor(g *cluster.GroupPosition, name string) *cluster.SubscriptionPolicy {
	if c := g.GetControl(); c != nil {
		if c.Deleted {
			return nil
		}
		if c.Policy != nil {
			return c.Policy
		}
	}
	if ids := t.Groups[name]; ids != nil {
		return &cluster.SubscriptionPolicy{Principals: ids, Protected: t.bootstrapProtected(name)}
	}
	return nil
}

// Matches evaluates only immutable fields. Both explicit publications
// and CDC events carry the logical key in Publication.
func (t *Topic) Matches(p *cluster.SubscriptionPolicy, event *cluster.TopicEvent) bool {
	if p == nil || event.GetPublication() == nil || !bytes.HasPrefix(event.Publication.Key, p.KeyPrefix) {
		return false
	}
	switch p.Kind {
	case cluster.EventKind_EVENT_KIND_UNSPECIFIED:
		return true
	case cluster.EventKind_EVENT_KIND_PUBLICATION:
		return event.Change == nil
	case cluster.EventKind_EVENT_KIND_PUT:
		return event.Change != nil && isPut(event.Change)
	case cluster.EventKind_EVENT_KIND_DELETE:
		return event.Change.GetDelete() != nil
	default:
		return false
	}
}

func Digest(b []byte) []byte { d := sha256.Sum256(b); return d[:] }
func Encode(m proto.Message) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(m)
}
func Fingerprint(m proto.Message) ([]byte, error) { b, err := Encode(m); return Digest(b), err }
func (t *Topic) Route(key []byte) *cluster.TopicPartition {
	return &cluster.TopicPartition{Keyspace: t.Keyspace, TopicId: t.ID, Partition: binary.BigEndian.Uint32(Digest(key)) % t.Partitions}
}

// Public requests carry the ordered vector. The coordinator distributes its
// entries to individual mutations only when creating a 2PC write set.
func (p *Policy) Validate(tx *cluster.TxnRef, mutations []*kv.Mutation, publications []*kv.Publication, distributed bool) error {
	count := 0
	check := func(pub *kv.Publication) error {
		count++
		if count > MaxPublications || len(pub.GetPayload()) > MaxPayload {
			return ErrFull
		}
		if len(pub.GetKey()) == 0 || len(pub.Key) > 16384 || pub.Ordinal >= MaxPublications {
			return ErrInvalid
		}
		t := p.Topic(tx.GetKeyspace(), pub.TopicId)
		if t == nil || !slices.Contains(t.Publishers, tx.GetCoordinatorId()) {
			return ErrDenied
		}
		return p.Admit(tx.Keyspace, pub)
	}
	var ords [MaxPublications]bool
	for _, m := range mutations {
		if m == nil || !distributed && len(m.Publications) != 0 {
			return ErrInvalid
		}
		if m.GetPublishOnly() != nil && (distributed || len(mutations) != 1 || len(publications) != 1) {
			return ErrInvalid
		}
		for _, pub := range m.Publications {
			if err := check(pub); err != nil {
				return err
			}
			if !bytes.Equal(pub.Key, m.Key) || ords[pub.Ordinal] {
				return ErrInvalid
			}
			ords[pub.Ordinal] = true
		}
	}
	for _, pub := range publications {
		if err := check(pub); err != nil {
			return err
		}
		if distributed || pub.Ordinal != 0 || !slices.ContainsFunc(mutations, func(m *kv.Mutation) bool { return bytes.Equal(m.Key, pub.Key) }) {
			return ErrInvalid
		}
	}
	return nil
}

// Project derives obligations both when reserving a participant and when
// resolving a durable commit. Guards, internal messages and absent deletes
// generate no CDC events. Explicit publications are independent of CDC.
func (p *Policy) Project(tx *cluster.TxnRef, m *kv.Mutation, explicit []*kv.Publication, exists bool, ts, admitted uint64) ([]*cluster.TopicEvent, error) {
	if m == nil {
		return nil, nil
	}
	var result []*cluster.TopicEvent
	var id []byte
	add := func(pub *kv.Publication, ord uint32, change *kv.Mutation) error {
		if id == nil {
			ref := tx
			if len(tx.OperationId) > 0 {
				ref = &cluster.TxnRef{ClusterIncarnation: tx.ClusterIncarnation, Keyspace: tx.Keyspace, CoordinatorId: tx.CoordinatorId, OperationId: tx.OperationId}
			}
			var err error
			id, err = Fingerprint(ref)
			if err != nil {
				return err
			}
		}
		header := binary.BigEndian.AppendUint32(bytes.Clone(id), ord)
		// CDC ordinals distinguish registrations. The logical key distinguishes
		// several mutations matched by one registration in the same operation.
		if change != nil {
			header = append(header, m.Key...)
		}
		e := &cluster.TopicEvent{EventId: Digest(header), TransactionId: id, Publication: &kv.Publication{
			TopicId: pub.TopicId, RoutingRevision: pub.RoutingRevision, Key: m.Key, Payload: pub.Payload, Ordinal: ord}, CommitTs: ts, Change: change, SourceUnixMillis: admitted}
		t := p.Topic(tx.Keyspace, pub.TopicId)
		if t == nil {
			return ErrDenied
		}
		if proto.Size(e)+32 > t.RetentionBytes {
			return ErrFull
		}
		result = append(result, e)
		return nil
	}
	for i, pub := range explicit {
		if bytes.Equal(m.Key, pub.Key) {
			if err := add(pub, uint32(i), nil); err != nil {
				return nil, err
			}
		}
	}
	for _, pub := range m.Publications {
		if err := add(pub, pub.Ordinal, nil); err != nil {
			return nil, err
		}
	}
	if p != nil && (m.GetDelete() != nil && exists || isPut(m)) {
		for i, t := range p.topics {
			r := t.ChangeRange
			if r == nil || t.Keyspace != tx.Keyspace || bytes.Compare(m.Key, r.Start) < 0 || len(r.End) > 0 && bytes.Compare(m.Key, r.End) >= 0 {
				continue
			}
			change := &kv.Mutation{Key: m.Key, Operation: m.Operation}
			if err := add(&kv.Publication{TopicId: t.ID}, changeOrdinal+uint32(i), change); err != nil {
				return nil, err
			}
		}
	}
	return result, nil
}

func isPut(m *kv.Mutation) bool { _, ok := m.Operation.(*kv.Mutation_PutValue); return ok }

// ValidName checks the spelling of a Topic, Group or Consumer.
func ValidName(name string) bool { return valid(name) }

// ValidPosition checks identifiers independently of mutable authorization.
func ValidPosition(topic *cluster.TopicPartition, group string) bool {
	return valid(topic.GetKeyspace()) && valid(topic.GetTopicId()) && valid(group)
}
