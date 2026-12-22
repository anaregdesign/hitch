package messaging

import (
	"bytes"
	"errors"
	"math"
	"slices"
	"sort"
	"strings"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

var ErrExpired = errors.New("requested message history expired")

func validReason(s string) bool { return len(s) <= 128 && strings.TrimSpace(s) != "" }

// Access must be evaluated on the same quorum image as the transition.
// An override (even a deletion) wins over every bootstrap grant.
func (t *Topic) Access(s *cluster.TopicPartitionState, group, principal, consumer string) (*cluster.SubscriptionPolicy, error) {
	g := FindGroup(s, group)
	p := t.PolicyFor(g, group)
	if p == nil || !slices.Contains(p.Principals, principal) {
		return nil, ErrDenied
	}
	a := g.GetControl().GetAssignment()
	if a != nil && (a.Principal == "" || a.Principal != principal || a.Consumer != consumer) {
		return nil, ErrFenced
	}
	return p, nil
}

func (t *Topic) validPolicy(p *cluster.SubscriptionPolicy) bool {
	if p == nil || len(p.Principals) == 0 || proto.Size(p) > 512 ||
		p.Kind < 0 || p.Kind > cluster.EventKind_EVENT_KIND_DELETE {
		return false
	}
	for i, principal := range p.Principals {
		if principal == "" || len(principal) > 128 || strings.ContainsRune(principal, 0) || slices.Contains(p.Principals[:i], principal) {
			return false
		}
	}
	if p.Protected {
		return p.ReplayMillis == 0 && p.ReplayBytes == 0
	}
	return !t.RetainUntilAck && p.MaxNacks == 0 && p.ReplayMillis >= 0 && p.ReplayMillis <= t.RetentionMillis && p.ReplayBytes <= uint32(t.RetentionBytes)
}

func (t *Topic) position(s *cluster.TopicPartitionState, name string, p *cluster.SubscriptionPolicy) *cluster.GroupPosition {
	if g := FindGroup(s, name); g != nil {
		return g
	}
	g := &cluster.GroupPosition{Group: name}
	if p != nil && !p.Protected {
		g.Next = t.ReplayFloor(s, p)
	}
	return g
}

func (t *Topic) Inspect(s *cluster.TopicPartitionState, in *cluster.InspectRequest, principal string, operator bool) (*cluster.InspectResponse, error) {
	if !valid(in.Group) {
		return nil, ErrInvalid
	}
	p := t.PolicyFor(FindGroup(s, in.Group), in.Group)
	if !operator && (p == nil || !slices.Contains(p.Principals, principal)) {
		return nil, ErrDenied
	}
	g := t.position(s, in.Group, p)
	c := g.Control
	out := &cluster.InspectResponse{
		Incarnation: in.Target.GetClusterIncarnation(), Exists: p != nil,
		Revision: c.GetAudit().GetRevision(), Generation: c.GetGeneration(),
		NextOffset: g.Next, OldestOffset: t.ReplayFloor(s, p), EndOffset: s.Next,
		OutstandingRanges: uint32(len(g.Ranges)), Epoch: g.Epoch, LeaseUntilMillis: g.LeaseUntilMillis,
		Policy: p, Assignment: c.GetAssignment(), Audit: c.GetAudit(),
		RoutingRevision: t.Revision(), LeaseActive: g.Owner != "" && g.LeaseUntilMillis > s.NowMillis, CapacityBytes: uint64(t.RetentionBytes), Owner: g.Owner, Partitions: t.Partitions,
		PolicyDigest: t.DefinitionDigest(), DeadLetterInfo: g.DeadLetter,
	}
	out.OffsetExpired = out.Exists && g.Next < out.OldestOffset
	for _, r := range g.Ranges {
		if r.Completed {
			out.CompletedRanges++
		}
	}
	if n := g.Nack; n != nil {
		out.LastReason = n.Reason
		if !n.Quarantined {
			out.NackCount = n.Attempts
		}
	}
	for _, e := range s.History {
		size := uint64(proto.Size(e))
		out.RetainedBytes += size
		if out.Exists && e.Offset >= max(g.Next, out.OldestOffset) {
			if out.PendingBytes == 0 {
				out.OldestAgeMillis = max(0, s.NowMillis-e.AcceptedUnixMillis)
			}
			out.PendingBytes += size
		}
		if g.DeadLetter != nil && g.DeadLetter.Offset == e.Offset {
			out.DeadLetter = e
		}
	}
	if g.DeadLetter != nil && out.DeadLetter == nil {
		return nil, ErrInvalid
	}
	return out, nil
}

func (t *Topic) start(s *cluster.TopicPartitionState, in *cluster.ControlRequest, p *cluster.SubscriptionPolicy) (uint64, error) {
	low := t.ReplayFloor(s, p)
	switch x := in.Start.(type) {
	case *cluster.ControlRequest_Earliest:
		if x.Earliest {
			return low, nil
		}
	case *cluster.ControlRequest_Latest:
		if x.Latest {
			return s.Next, nil
		}
	case *cluster.ControlRequest_Offset:
		if x.Offset < low {
			return 0, ErrExpired
		}
		if x.Offset <= s.Next {
			return x.Offset, nil
		}
	case *cluster.ControlRequest_UnixMillis:
		if x.UnixMillis < 0 {
			return 0, ErrInvalid
		}
		rows := s.History[low-(s.Next-uint64(len(s.History))):]
		if low > 0 && (len(rows) == 0 || x.UnixMillis <= rows[0].AcceptedUnixMillis) {
			return 0, ErrExpired
		}
		i := sort.Search(len(rows), func(i int) bool { return rows[i].AcceptedUnixMillis >= x.UnixMillis })
		return low + uint64(i), nil
	}
	return 0, ErrInvalid
}

func revoke(g *cluster.GroupPosition) error {
	if g.Epoch == math.MaxUint64 {
		return ErrFull
	}
	g.Epoch++
	g.Owner, g.Principal, g.Incarnation = "", "", nil
	g.LeaseUntilMillis, g.Ranges, g.LastAck = 0, nil, nil
	return nil
}

func (t *Topic) slots(s *cluster.TopicPartitionState) int {
	n := len(t.Groups)
	for _, g := range s.Groups {
		if _, ok := t.Groups[g.GetGroup()]; !ok {
			n++
		}
	}
	return n
}

func (t *Topic) Control(s *cluster.TopicPartitionState, in *cluster.ControlRequest, actor string) (*cluster.ControlResponse, error) {
	if !valid(in.Group) || !validReason(in.Reason) || len(in.ExpectedIncarnation) == 0 {
		return nil, ErrInvalid
	}
	if !bytes.Equal(in.ExpectedIncarnation, in.Target.GetClusterIncarnation()) {
		return nil, ErrFenced
	}
	old := FindGroup(s, in.Group)
	policy := t.PolicyFor(old, in.Group)
	g := proto.CloneOf(t.position(s, in.Group, policy))
	if g.Control == nil {
		g.Control = new(cluster.GroupControl)
	}
	c := g.Control
	audit := c.Audit
	q := proto.CloneOf(in)
	q.Target = nil
	digest, err := Fingerprint(q)
	if err != nil {
		return nil, ErrInvalid
	}
	if audit != nil && audit.Actor == actor && bytes.Equal(audit.Digest, digest) {
		return &cluster.ControlResponse{Revision: audit.Revision, Generation: c.Generation}, nil
	}
	if in.ExpectedRevision != audit.GetRevision() || in.ExpectedNext != nil && *in.ExpectedNext != g.Next {
		return nil, ErrFenced
	}
	if in.ExpectedRevision == math.MaxUint64 {
		return nil, ErrFull
	}
	before := g.Next
	invalidate, err := t.change(s, g, policy, in)
	if err != nil {
		return nil, err
	}
	if invalidate {
		if c.Generation == math.MaxUint64 {
			return nil, ErrFull
		}
		c.Generation++
		if err := revoke(g); err != nil {
			return nil, err
		}
	}
	c.Audit = &cluster.ControlAudit{
		Actor: actor, Action: in.Action, Reason: in.Reason, UnixMillis: s.NowMillis,
		PreviousOffset: before, NextOffset: g.Next, Digest: digest,
		Revision: in.ExpectedRevision + 1, Incarnation: bytes.Clone(in.ExpectedIncarnation),
	}
	if old == nil {
		if policy == nil && t.slots(s) >= t.slotCapacity() {
			return nil, ErrFull
		}
		s.Groups = append(s.Groups, g)
	} else {
		s.Groups[slices.Index(s.Groups, old)] = g
	}
	t.Trim(s)
	return &cluster.ControlResponse{Revision: c.Audit.Revision, Generation: c.Generation}, nil
}

// change evaluates one private copy. A failed CAS cannot mutate the live slot.
func (t *Topic) change(s *cluster.TopicPartitionState, g *cluster.GroupPosition, p *cluster.SubscriptionPolicy, in *cluster.ControlRequest) (bool, error) {
	const (
		create  = cluster.ControlAction_CONTROL_ACTION_CREATE
		update  = cluster.ControlAction_CONTROL_ACTION_UPDATE
		seek    = cluster.ControlAction_CONTROL_ACTION_SEEK
		remove  = cluster.ControlAction_CONTROL_ACTION_DELETE
		assign  = cluster.ControlAction_CONTROL_ACTION_ASSIGN
		release = cluster.ControlAction_CONTROL_ACTION_RELEASE_DEAD_LETTER
	)
	a := in.Action
	if (a == create || a == update) != (in.Policy != nil) || (a == seek || a == create) != (in.Start != nil) ||
		(a == assign) != (in.Assignment != nil) || (a == release) != (len(in.DeadLetterId) > 0) ||
		in.Policy != nil && !t.validPolicy(in.Policy) || in.ReleaseProtection && in.ExpectedNext == nil {
		return false, ErrInvalid
	}
	if (a == create) != (p == nil) || g.DeadLetter != nil && a != release && a != assign {
		return false, ErrFenced
	}
	c := g.Control
	switch a {
	case create, seek:
		if a == create {
			p = in.Policy
			c.Policy = proto.CloneOf(p)
			c.Assignment = nil
			c.Deleted = false
		}
		if a == seek && in.ExpectedNext == nil {
			return false, ErrInvalid
		}
		off, err := t.start(s, in, p)
		if err != nil {
			return false, err
		}
		if a == seek && p.Protected && off > g.Next && !in.ReleaseProtection {
			return false, ErrFenced
		}
		g.Next, g.Nack = off, nil
	case update:
		if !bytes.Equal(in.Policy.KeyPrefix, p.KeyPrefix) || in.Policy.Kind != p.Kind {
			return false, ErrInvalid
		}
		if p.Protected && !in.Policy.Protected && !in.ReleaseProtection {
			return false, ErrFenced
		}
		if in.Policy.Protected && g.Next < t.ReplayFloor(s, p) {
			return false, ErrExpired
		}
		c.Policy = proto.CloneOf(in.Policy)
		if c.Policy.MaxNacks == 0 {
			g.Nack = nil
		}
	case remove:
		if p.Protected && !in.ReleaseProtection {
			return false, ErrFenced
		}
		c.Deleted, c.Policy, c.Assignment, g.Nack = true, nil, nil, nil
	case assign:
		next := in.Assignment
		prior := c.Assignment
		if next.Revision <= prior.GetRevision() {
			return false, ErrFenced
		}
		if next.Principal != "" || next.Consumer != "" {
			if !valid(next.Consumer) || !slices.Contains(p.Principals, next.Principal) {
				return false, ErrInvalid
			}
		}
		c.Assignment = proto.CloneOf(next)
		return prior == nil || prior.Consumer != next.Consumer || prior.Principal != next.Principal, nil
	case release:
		if !in.ReleaseProtection || g.DeadLetter == nil {
			return false, ErrFenced
		}
		i := g.DeadLetter.Offset - (s.Next - uint64(len(s.History)))
		if i >= uint64(len(s.History)) || !bytes.Equal(in.DeadLetterId, s.History[i].EventId) {
			return false, ErrFenced
		}
		g.DeadLetter = nil
		return false, nil
	default:
		return false, ErrInvalid
	}
	return true, nil
}

// CheckPositions validates the durable references without reading payloads.
// It also applies to restored rows before the first subscriber connects.
func (t *Topic) CheckPositions(s *cluster.TopicPartitionState, oldest uint64) error {
	if t.slots(s) > t.slotCapacity() || oldest > s.Next {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(s.Groups))
	for _, g := range s.Groups {
		if !valid(g.GetGroup()) || seen[g.Group] || g.Next > s.Next {
			return ErrInvalid
		}
		seen[g.Group] = true
		if c := g.Control; c != nil {
			if c.GetAudit().GetRevision() == 0 || c.Generation == 0 || len(c.Audit.Digest) != 32 || c.Policy != nil && !t.validPolicy(c.Policy) {
				return ErrInvalid
			}
			if c.Deleted {
				if g.DeadLetter != nil || g.Owner != "" || len(g.Ranges) > 0 || c.Policy != nil {
					return ErrInvalid
				}
				continue
			}
		}
		p := t.PolicyFor(g, g.Group)
		if p == nil {
			return ErrInvalid
		}
		if d := g.DeadLetter; d != nil && (p.MaxNacks == 0 || d.Offset >= g.Next || d.Offset < oldest) {
			return ErrInvalid
		}
	}
	floor := t.ProtectedFloor(s)
	if oldest > floor || t.RetainUntilAck && oldest != floor {
		return ErrInvalid
	}
	return nil
}

// ReleaseAssignment relinquishes one observed lease. Validate on the same
// image as revoke so a late retry cannot revoke a successor's assignment.
func (t *Topic) ReleaseAssignment(s *cluster.TopicPartitionState, in *cluster.ReleaseAssignmentRequest, principal string) error {
	inc := in.Target.GetClusterIncarnation()
	if !valid(in.Consumer) || !valid(in.Group) || len(inc) == 0 || in.Epoch == 0 {
		return ErrInvalid
	}
	if _, err := t.Access(s, in.Group, principal, in.Consumer); err != nil {
		return err
	}
	g := FindGroup(s, in.Group)
	if g == nil || g.Principal != principal || g.Owner != in.Consumer ||
		g.GetControl().GetGeneration() != in.Generation || g.Epoch != in.Epoch ||
		!bytes.Equal(g.Incarnation, inc) || g.LeaseUntilMillis <= s.NowMillis {
		return ErrFenced
	}
	// Reserve an epoch for the next acquisition as well as this revocation.
	if g.Epoch >= math.MaxUint64-1 {
		return ErrFull
	}
	return revoke(g)
}
