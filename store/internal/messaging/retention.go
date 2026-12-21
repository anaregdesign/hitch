package messaging

import (
	"sort"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

// ProtectedFloor is the first mandatory offset, independent of replay
// preferences. A never-opened protected bootstrap Group pins zero. Slots
// are unique by Group, including tombstones and online overrides.
func (t *Topic) ProtectedFloor(s *cluster.TopicPartitionState) uint64 {
	missing := len(t.ProtectedGroups)
	if t.RetainUntilAck {
		missing = len(t.Groups)
	}
	floor := s.Next
	for _, g := range s.Groups {
		protected := t.bootstrapProtected(g.Group)
		if protected {
			missing--
		}
		if g.Control != nil {
			protected = t.PolicyFor(g, g.Group).GetProtected()
		}
		if protected {
			floor = min(floor, g.Next)
		}
		if g.DeadLetter != nil {
			floor = min(floor, g.DeadLetter.Offset)
		}
	}
	if missing != 0 {
		return 0
	}
	return floor
}

// Only a byte budget narrower than the physical cap can expire a cursor
// without also moving the physical floor.
func (t *Topic) replayLimits(p *cluster.SubscriptionPolicy) (int64, int) {
	if t.RetainUntilAck || p.GetProtected() {
		return 0, 0
	}
	age := t.RetentionMillis
	if p.GetReplayMillis() > 0 {
		age = min(age, p.ReplayMillis)
	}
	if free := int(p.GetReplayBytes()); free > 0 && free < t.RetentionBytes {
		return age, free
	}
	return age, 0
}

// ReplayWatch stores only hints for a visible cursor. Applied notices
// contain a retained length but no event payloads or acceptance times.
type ReplayWatch struct {
	accepted, age int64
	tail          uint64
	narrowBytes   bool
}

// WatchReplay samples the same quorum image as a successful Subscribe.
// Changes to the cursor or policy independently wake or fence the stream.
func (t *Topic) WatchReplay(s *cluster.TopicPartitionState, g *cluster.GroupPosition) ReplayWatch {
	if g.Next == s.Next {
		return ReplayWatch{}
	}
	age, free := t.replayLimits(t.PolicyFor(g, g.Group))
	if age == 0 {
		return ReplayWatch{}
	}
	base := s.Next - uint64(len(s.History))
	return ReplayWatch{accepted: s.History[g.Next-base].AcceptedUnixMillis,
		age: age, tail: s.Next, narrowBytes: free > 0}
}

// NeedsCheck tests expiry without adding the TTL to a signed timestamp.
// For a narrower byte budget, re-read on append to measure the new suffix.
func (w ReplayWatch) NeedsCheck(now int64, tail uint64) bool {
	return w.age > 0 && (w.accepted <= now-w.age || w.narrowBytes && tail > w.tail)
}

// ReplayFloor is the first offset visible to a Group. A protected pin
// may keep more rows than replay readers are entitled to see. A nil
// policy selects the Topic's replay limits.
func (t *Topic) ReplayFloor(s *cluster.TopicPartitionState, p *cluster.SubscriptionPolicy) uint64 {
	low := s.Next - uint64(len(s.History))
	age, free := t.replayLimits(p)
	if age == 0 {
		return low
	}
	// Acceptance time is nondecreasing even across leader changes.
	first := sort.Search(len(s.History), func(i int) bool {
		return s.History[i].AcceptedUnixMillis > s.NowMillis-age
	})
	if free > 0 {
		for i := len(s.History) - 1; i >= first; i-- {
			free -= proto.Size(s.History[i])
			if free < 0 {
				return low + uint64(i+1)
			}
		}
	}
	return low + uint64(first)
}

// Trim expires the common prefix without disturbing the source receipt.
func (t *Topic) Trim(s *cluster.TopicPartitionState) {
	t.trimBefore(s, t.ProtectedFloor(s))
}

func (t *Topic) trimBefore(s *cluster.TopicPartitionState, floor uint64) {
	low := s.Next - uint64(len(s.History))
	if floor <= low {
		return
	}
	if !t.RetainUntilAck {
		floor = min(floor, t.ReplayFloor(s, nil))
	}
	s.History = s.History[floor-low:]
}
