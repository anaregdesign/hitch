package mvcc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

var TopicRegistryKey = []byte{0, 9}

func (m *Machine) Messaging() *messaging.Policy { return m.policy }

func readRegistry(db *tarp.DB) (*messaging.Registry, error) {
	raw, err := db.Get(TopicRegistryKey)
	if errors.Is(err, tarp.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r := new(messaging.Registry)
	if len(raw) > messaging.MaxRegistryBytes || json.Unmarshal(raw, r) != nil {
		return nil, errCorrupt
	}
	return r, nil
}

func TopicCommand(v *cluster.InstallTopicRequest) ([]byte, error) {
	return command(topicUpdate, nil, v)
}

// Bind a conditional partition write to both the head and the definition.
// In particular a delayed write to a previously empty partition cannot
// install its old grants on a newly created Topic.
func RevisionDigest(digest []byte, rev uint64) []byte {
	if rev <= 1 {
		return digest
	}
	sum := sha256.Sum256(binary.BigEndian.AppendUint64(bytes.Clone(digest), rev))
	return sum[:]
}

func (m *Machine) applyTopic(batch *tarp.WriteBatch, payload []byte) (*messaging.Registry, error) {
	v := new(cluster.InstallTopicRequest)
	if unmarshalCommand(payload, v) != nil || v.Change == nil || m.policy == nil {
		return nil, ErrInvalid
	}
	if err := m.checkActiveTarget(v.Target); err != nil {
		return nil, err
	}
	q := v.Change
	if !bytes.Equal(q.Incarnation, m.target.ClusterIncarnation) {
		return nil, ErrIncarnation
	}
	r := m.policy.Registry()
	if v.Revision == r.Serial {
		rec, ok, err := r.Completed(q)
		if ok && err == nil && (v.Phase == "activate" && rec.Accepted || v.Phase == "cancel" && !rec.Accepted) {
			return nil, nil
		}
		return nil, ErrTxnConflict
	}
	if v.Revision != r.Serial+1 {
		return nil, ErrTxnConflict
	}
	var next *messaging.Registry
	if v.Phase == "fence" {
		var err error
		next, err = r.Begin(m.policy, q)
		if err != nil {
			return nil, ErrTxnConflict
		}
	} else {
		if !proto.Equal(r.Pending, q) {
			return nil, ErrTxnConflict
		}
		switch v.Phase {
		case "drain":
			return nil, m.checkSources(q)
		case "seal":
			if err := m.checkDestinations(q, nil); err != nil {
				return nil, err
			}
			staged := *r
			staged.Decision = "sealed"
			next = &staged
		case "activate":
			if r.Decision != "sealed" {
				return nil, ErrTxnConflict
			}
			if q.Delete {
				if err := m.checkDestinations(q, batch); err != nil {
					return nil, err
				}
			}
			next = r.Finish(true)
		case "cancel":
			next = r.Finish(false)
		default:
			return nil, ErrInvalid
		}
	}
	raw, err := json.Marshal(next)
	if err != nil || len(raw) > messaging.MaxRegistryBytes {
		return nil, ErrTooLarge
	}
	batch.Put(TopicRegistryKey, raw)
	return next, nil
}

// Every source is fenced first. Inspect all events of a mixed queue and
// every reserved intent. The other Topics remain writable.
func (m *Machine) checkSources(q *cluster.ChangeTopicRequest) error {
	ctx := context.Background()
	snap, err := m.db.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	for _, family := range []byte{reservedFamily, outboxFamily} {
		for item, err := range snap.ScanRange(ctx, splitSeedBound(family, family, m.bounds.Start), splitSeedBound(family, family+1, m.bounds.End)) {
			if err != nil {
				return err
			}
			ks, key, ok := SplitPhysicalPosition(item.Key[1:])
			if !ok {
				return errCorrupt
			}
			if ks != q.Keyspace {
				continue
			}
			if family == reservedFamily {
				hold, err := loadIntent(ctx, snap, ks, key)
				if err != nil {
					return err
				}
				if hold == nil || hold.mutation == nil {
					return errCorrupt
				}
				for _, pub := range hold.mutation.Publications {
					if pub.TopicId == q.TopicId {
						return ErrPending
					}
				}
			} else {
				h, err := parseHead(item.Value, false)
				if err != nil {
					return err
				}
				queued, err := h.queue(ctx, snap, ks, key, h.next)
				if err != nil {
					return err
				}
				for _, event := range queued.Events {
					if event.Publication.GetTopicId() == q.TopicId {
						return ErrPending
					}
				}
			}
		}
	}
	return nil
}

// A sealed partition rejects all new head writes, including delayed
// pre-seal appends. No event payload is read for a quota or cursor check.
func (m *Machine) checkDestinations(q *cluster.ChangeTopicRequest, retire *tarp.WriteBatch) error {
	old := m.policy.Topic(q.Keyspace, q.TopicId)
	if old == nil {
		return nil
	}
	t, err := (messaging.Entry{Definition: q.Definition, Revision: q.ExpectedRevision + 1}).Decode(m.policy)
	if err != nil {
		return ErrInvalid
	}
	ctx := context.Background()
	snap, err := m.db.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	retired := 0
	for item, err := range snap.ScanRange(ctx, splitSeedBound(topicFamily, topicFamily, m.bounds.Start), splitSeedBound(topicFamily, topicFamily+1, m.bounds.End)) {
		if err != nil {
			return err
		}
		ks, key, ok := SplitPhysicalPosition(item.Key[1:])
		if !ok {
			return errCorrupt
		}
		if ks != q.Keyspace {
			continue
		}
		h, err := parseHead(item.Value, true)
		if err != nil {
			return err
		}
		s, err := h.topic(ctx, snap, ks, key, false)
		if err != nil {
			return err
		}
		if s.Topic.GetTopicId() != q.TopicId {
			continue
		}
		if t != nil && int(h.eventBytes) > t.RetentionBytes {
			return ErrInvalid
		}
		if q.Delete || t.Partitions != old.Partitions {
			s.Groups, err = h.positions(ctx, snap, ks, key)
			if err != nil {
				return err
			}
			if old.ProtectedFloor(s) != s.Next {
				return ErrInvalid
			}
		}
		if q.Delete {
			retired += len(item.Key) + 32
			if retired > MaxCommandBytes/2 {
				return ErrTooLarge
			}
			if retire != nil {
				retire.Delete(item.Key)
			}
		}
	}
	return nil
}

func (m *Machine) ObserveTopics(fn func(*cluster.ChangeTopicRequest)) { m.topicApplied = fn }
