package messaging

import (
	"bytes"
	"encoding/json"
	"maps"
	"math"
	"reflect"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

// Registry is an immutable copy-on-write decision log. Serial fences delayed
// install RPCs, including the ones from a cancelled attempt. Never discard
// tombstones or operation receipts to make space for a newer change.
const MaxRegistryBytes = 4 << 20

type Registry struct {
	Serial   uint64
	Entries  map[string]Entry
	Receipts map[string]Receipt
	Pending  *cluster.ChangeTopicRequest
	Decision string
}
type Entry struct {
	Revision   uint64
	Definition []byte
}
type Receipt struct {
	Digest   []byte
	Accepted bool
}
type installed struct {
	registry *Registry
	byName   map[string]*Topic
}

func index(space, id string) string { return space + "\x00" + id }

func (p *Policy) Fork() *Policy {
	if p == nil {
		return nil
	}
	return &Policy{topics: p.topics, digest: p.digest}
}
func (p *Policy) Registry() *Registry {
	if p != nil {
		if i := p.live.Load(); i != nil {
			return i.registry
		}
	}
	return &Registry{}
}
func (p *Policy) Install(r *Registry) error {
	if r == nil {
		if p != nil {
			p.live.Store(nil)
		}
		return nil
	}
	if p == nil {
		return ErrInvalid
	}
	next := &installed{registry: r, byName: make(map[string]*Topic, len(r.Entries))}
	for key, e := range r.Entries {
		t, err := e.Decode(p)
		if err != nil || e.Revision == 0 || t != nil && key != index(t.Keyspace, t.ID) {
			return ErrInvalid
		}
		next.byName[key] = t
	}
	p.live.Store(next)
	return nil
}
func (e Entry) Decode(p *Policy) (*Topic, error) {
	if len(e.Definition) == 0 {
		return nil, nil
	}
	one, err := Parse("[" + string(e.Definition) + "]")
	if err != nil || len(one.topics) != 1 {
		return nil, ErrInvalid
	}
	t := &one.topics[0]
	t.policyDigest = p.Fingerprint()
	t.routingRevision = e.Revision
	return t, nil
}
func (r *Registry) Current(p *Policy, space, id string) (*Topic, uint64, error) {
	if e, ok := r.Entries[index(space, id)]; ok {
		t, err := e.Decode(p)
		return t, e.Revision, err
	}
	if t := p.bootstrap(space, id); t != nil {
		return t, 1, nil
	}
	return nil, 0, nil
}
func (r *Registry) Frozen(space, id string) bool {
	return r != nil && r.Pending != nil && r.Pending.Keyspace == space && r.Pending.TopicId == id
}
func (p *Policy) Admit(space string, pub *kv.Publication) error {
	t := p.Topic(space, pub.TopicId)
	if t == nil {
		return ErrDenied
	}
	if !t.MatchesRevision(pub.RoutingRevision) || p.Registry().Frozen(space, pub.TopicId) {
		return ErrFenced
	}
	return nil
}
func (t *Topic) MatchesRevision(rev uint64) bool {
	return rev == t.Revision() || rev == 0 && t.Revision() == 1
}

func (r *Registry) Completed(q *cluster.ChangeTopicRequest) (Receipt, bool, error) {
	rec, ok := r.Receipts[index(q.Keyspace, q.TopicId)+"\x00"+q.OperationId]
	if ok {
		digest, _ := Fingerprint(q)
		if !bytes.Equal(rec.Digest, digest) {
			return Receipt{}, false, ErrFenced
		}
	}
	return rec, ok, nil
}

func (r *Registry) Begin(p *Policy, q *cluster.ChangeTopicRequest) (*Registry, error) {
	if p == nil || q == nil || !valid(q.TopicId) || !valid(q.Keyspace) || !valid(q.OperationId) || len(q.Incarnation) != 16 || q.More || q.Offset != 0 || q.ExpectedRevision == math.MaxUint64 || r.Serial == math.MaxUint64 {
		return nil, ErrInvalid
	}
	if r.Pending != nil {
		if proto.Equal(r.Pending, q) {
			return r, nil
		}
		return nil, ErrFenced
	}
	if _, done, err := r.Completed(q); done || err != nil {
		return nil, ErrFenced
	}
	old, rev, err := r.Current(p, q.Keyspace, q.TopicId)
	if err != nil || rev != q.ExpectedRevision {
		return nil, ErrFenced
	}
	if q.Delete {
		if len(q.Definition) != 0 || old == nil || old.ChangeRange != nil {
			return nil, ErrInvalid
		}
	} else {
		t, err := (Entry{Revision: rev + 1, Definition: q.Definition}).Decode(p)
		if err != nil || t == nil || t.ID != q.TopicId || t.Keyspace != q.Keyspace || t.ChangeRange != nil {
			return nil, ErrInvalid
		}
		if old != nil {
			if old.ChangeRange != nil || t.Partitions < old.Partitions {
				return nil, ErrInvalid
			}
			a, b := *old, *t
			a.Partitions = b.Partitions
			a.RetentionBytes = b.RetentionBytes
			a.routingRevision = b.routingRevision
			if !reflect.DeepEqual(a, b) {
				return nil, ErrInvalid
			}
		}
	}
	next := *r
	next.Pending = proto.CloneOf(q)
	for _, reg := range []*Registry{&next, next.Finish(true), next.Finish(false)} {
		b, err := json.Marshal(reg)
		if err != nil || len(b) > MaxRegistryBytes-64 {
			return nil, ErrFull
		}
	}
	return &next, nil
}
func (r *Registry) Finish(accept bool) *Registry {
	q := r.Pending
	next := *r
	next.Pending = nil
	next.Decision = ""
	next.Serial++
	if accept {
		next.Entries = maps.Clone(r.Entries)
		if next.Entries == nil {
			next.Entries = make(map[string]Entry)
		}
		next.Entries[index(q.Keyspace, q.TopicId)] = Entry{Revision: q.ExpectedRevision + 1, Definition: q.Definition}
	}
	next.Receipts = maps.Clone(r.Receipts)
	if next.Receipts == nil {
		next.Receipts = make(map[string]Receipt)
	}
	digest, _ := Fingerprint(q)
	next.Receipts[index(q.Keyspace, q.TopicId)+"\x00"+q.OperationId] = Receipt{Digest: digest, Accepted: accept}
	return &next
}

func (p *Policy) Current(t *Topic) bool {
	actual := p.Topic(t.Keyspace, t.ID)
	return actual != nil && actual.Revision() == t.Revision()
}
