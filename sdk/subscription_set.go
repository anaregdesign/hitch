package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"sync"

	"connectrpc.com/connect"
)

// SubscriptionMember selects one independently acknowledged assignment.
// Supply the cluster incarnation from Inspect. Each member has at most one
// outstanding delivery. MaxEvents and MaxBytes bound an individual frame.
type SubscriptionMember struct {
	Keyspace            string
	Subscription        Subscription
	MaxEvents, MaxBytes uint32
}

// SubscriptionLimits bounds outstanding frames across the entire logical
// stream, including all Store streams. Each member must fit individually.
type SubscriptionLimits struct {
	MaxEvents, MaxBytes, MaxInFlight uint32
}

// MemberDelivery contains either a successful frame (including heartbeat)
// or a member error. Expired positions also include the lost interval.
// Use Release or Park for every success. Neither acknowledges a delivery.
type MemberDelivery struct {
	Index    int
	Delivery *Delivery
	Err      error
	give     func(bool) func()
}

// Release returns flow control credit. Stop using the payload before calling.
func (d *MemberDelivery) Release() {
	if d.give != nil {
		d.give(false)
	}
}

// Park returns credit and suspends this member. The returned idempotent
// function resumes from durable progress, so unacknowledged data can replay.
func (d *MemberDelivery) Park() func() {
	if d.give != nil {
		return d.give(true)
	}
	return func() {}
}

type setCommand struct {
	index int
	kind  commandKind
	value uint64
}
type commandKind uint8

const (
	releaseCredit commandKind = iota
	parkCredit
	resumeMember
	refreshMember
	grantMember
)

// SubscriptionSet has one reader. Concurrent credit returns, resumes,
// Refresh and Close are supported. The owner must close the set.
type SubscriptionSet struct {
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	frames    chan *MemberDelivery
	commands  chan setCommand
	mu        sync.Mutex
	aborted   []bool
	remaining int   // single reader
	err       error // published by closing done
}

// SubscribeMany receives messages across Keyspaces on the same client.
// The SDK keeps one logical stream, grouped by Store in Direct mode. A
// Gateway checks authorization before opening the underlying Direct set.
func (c *Client) SubscribeMany(ctx context.Context, members []SubscriptionMember, limits SubscriptionLimits) (*SubscriptionSet, error) {
	return c.subscribeSet(ctx, members, limits, nil)
}

func (c *Client) subscribeSet(ctx context.Context, members []SubscriptionMember, limits SubscriptionLimits, parked []uint32) (*SubscriptionSet, error) {
	if c == nil || c.streams == nil || c.streams.Err() != nil {
		return nil, invalidRequest("closed client")
	}
	if err := ctx.Err(); err != nil {
		return nil, publicError(err)
	}
	entries, err := validateMembers(members, limits, parked)
	if err != nil {
		return nil, err
	}
	b, ok := c.backend.(setBackend)
	if !ok {
		return nil, invalidRequest("messaging unavailable")
	}
	ctx, cancel := context.WithCancel(ctx)
	n := len(entries)
	s := &SubscriptionSet{ctx: ctx, cancel: cancel, done: make(chan struct{}), frames: make(chan *MemberDelivery, n), commands: make(chan setCommand, 2*n), aborted: make([]bool, n), remaining: n}
	stop := context.AfterFunc(c.streams, cancel)
	go func() {
		defer close(s.done)
		defer stop()
		defer cancel()
		s.err = normalizeError(s.runSet(b, entries, limits, c.operationTimeout))
	}()
	return s, nil
}

type memberState struct {
	SubscriptionMember
	parked, terminal       bool
	notice, pending, grant uint64
	held                   uint64
	sequence               uint64
	cost                   SubscriptionLimits
}

func validateMembers(members []SubscriptionMember, limits SubscriptionLimits, parked []uint32) ([]memberState, error) {
	if len(members) == 0 || uint64(len(members)) > math.MaxUint32 || len(members) > math.MaxInt/3 || limits.MaxEvents == 0 || limits.MaxEvents > 4096 || limits.MaxBytes == 0 || limits.MaxBytes > 256<<20 || limits.MaxInFlight == 0 || limits.MaxInFlight > 4096 {
		return nil, invalidRequest("invalid SubscribeMany membership or limits")
	}
	type key struct {
		space, topic, group string
		partition           uint32
	}
	seen := make(map[key]bool, len(members))
	entries := make([]memberState, len(members))
	for i, m := range members {
		sub := &m.Subscription
		id := key{m.Keyspace, sub.TopicID, sub.Group, sub.Partition}
		if !ValidKeyspace(m.Keyspace) || !sub.valid() || sub.MaxInFlight > 1 || len(sub.ClusterIncarnation) == 0 || !bytes.Equal(sub.ClusterIncarnation, members[0].Subscription.ClusterIncarnation) || seen[id] ||
			m.MaxEvents == 0 || m.MaxEvents > min(128, limits.MaxEvents) || m.MaxBytes == 0 || m.MaxBytes > min(4<<20, limits.MaxBytes) {
			return nil, invalidRequest("invalid or duplicate SubscribeMany member")
		}
		seen[id] = true
		sub.ClusterIncarnation = bytes.Clone(sub.ClusterIncarnation)
		if sub.ExpectedAssignmentEpoch != nil {
			n := *sub.ExpectedAssignmentEpoch
			sub.ExpectedAssignmentEpoch = &n
		}
		entries[i].SubscriptionMember = m
	}
	for _, i := range parked {
		if i >= uint32(len(entries)) || entries[i].parked {
			return nil, invalidRequest("invalid initially parked member")
		}
		entries[i].parked = true
	}
	return entries, nil
}

func (s *SubscriptionSet) received(d *MemberDelivery) {
	if d.Err == nil {
		return
	}
	if connect.CodeOf(d.Err) != connect.CodeAborted {
		s.remaining--
		return
	}
	s.mu.Lock()
	s.aborted[d.Index] = true
	s.mu.Unlock()
}

// Receive returns io.EOF once all members have reached terminal states.
// A fenced member can still resume through Refresh.
func (s *SubscriptionSet) Receive() (*MemberDelivery, error) {
	if s.remaining == 0 {
		return nil, io.EOF
	}
	if s.ctx.Err() == nil {
		select {
		case d := <-s.frames:
			if s.ctx.Err() == nil {
				s.received(d)
				return d, nil
			}
		case <-s.ctx.Done():
		}
	}
	<-s.done
	return nil, s.err
}

func (s *SubscriptionSet) Close() error {
	s.cancel()
	<-s.done
	return nil
}

func (s *SubscriptionSet) command(c setCommand) {
	select {
	case s.commands <- c:
	case <-s.ctx.Done():
	}
}

func (s *SubscriptionSet) credit(index int, id uint64) func(bool) func() {
	var once sync.Once
	return func(park bool) func() {
		resume := func() {}
		once.Do(func() {
			kind := releaseCredit
			if park {
				kind = parkCredit
				resume = sync.OnceFunc(func() { s.command(setCommand{index, resumeMember, 0}) })
			}
			s.command(setCommand{index, kind, id})
		})
		return resume
	}
}

// Refresh supplies an explicitly inspected epoch after an Aborted status.
// The incarnation, Group generation and consumer identity cannot change.
func (s *SubscriptionSet) Refresh(index int, epoch uint64) error {
	s.mu.Lock()
	if index < 0 || index >= len(s.aborted) || !s.aborted[index] {
		s.mu.Unlock()
		return invalidRequest("refresh requires an aborted member")
	}
	s.aborted[index] = false
	s.mu.Unlock()
	if err := s.ctx.Err(); err != nil {
		return publicError(err)
	}
	s.command(setCommand{index, refreshMember, epoch})
	return nil
}

func memberError(code connect.Code) error {
	return publicError(connect.NewError(code, errors.New("subscription member stopped")))
}
