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

// ReplayFloor is the first offset visible to a Group. A protected pin
// may keep more rows than replay readers are entitled to see. A nil
// policy selects the Topic's replay limits.
func (t *Topic) ReplayFloor(s *cluster.TopicPartitionState, p *cluster.SubscriptionPolicy) uint64 {
	low := s.Next - uint64(len(s.History))
	if t.RetainUntilAck || p.GetProtected() {
		return low
	}
	age := t.RetentionMillis
	if p.GetReplayMillis() > 0 {
		age = min(age, p.ReplayMillis)
	}
	// Acceptance time is nondecreasing even across leader changes.
	first := sort.Search(len(s.History), func(i int) bool {
		return s.History[i].AcceptedUnixMillis > s.NowMillis-age
	})
	// Append already enforces the physical byte cap. Only a narrower
	// logical budget needs to count the newest encoded rows again.
	if free := int(p.GetReplayBytes()); free > 0 && free < t.RetentionBytes {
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
