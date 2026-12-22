package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

const (
	maxSetMembers = 8192
	setChecks     = 4
)

type setStream = connect.BidiStream[cluster.SubscribeManyRequest, cluster.SubscribeManyResponse]

// Reserve a complete member window before the authoritative read. On
// completion charge just the frame that is actually handed to the caller.
type setCost struct{ frames, events, bytes uint32 }

func (c setCost) fits(free setCost) bool {
	return free.frames >= c.frames && free.events >= c.events && free.bytes >= c.bytes
}
func (c *setCost) debit(v setCost)  { c.frames -= v.frames; c.events -= v.events; c.bytes -= v.bytes }
func (c *setCost) refund(v setCost) { c.frames += v.frames; c.events += v.events; c.bytes += v.bytes }

type setPhase uint8

const (
	setReady setPhase = iota
	setOffered
	setReading
	setHeld
	setParked
	setFenced
	setTerminal
)

type setMember struct {
	in                       *cluster.SubscribeRequest
	topic                    *messaging.Topic
	waiter                   subscriptionWaiter
	phase                    setPhase
	dirty                    bool
	epoch, sent, seq, notice uint64
	lease, due               int64
	cost                     setCost
}

func (m *setMember) reserve() setCost { return setCost{1, m.in.MaxEvents, m.in.MaxBytes} }

// Opening again never uses a volatile receive position as a durable ACK.
func (m *setMember) reopen(epoch *uint64) {
	m.epoch, m.sent, m.lease, m.due = 0, 0, 0, 0
	if epoch != nil {
		m.in.ExpectedAssignmentEpoch = epoch
	}
	m.phase, m.dirty = setReady, true
}

func (m *setMember) resume() {
	var pin *uint64
	if m.epoch != 0 {
		epoch := m.epoch
		pin = &epoch
	}
	m.reopen(pin)
}

type subscriptionSet struct {
	members               []setMember
	notices               chan *subscriptionWaiter
	grants                []*setMember
	free                  setCost
	cursor, reading, live int
	principal             string
}

func badSet() error {
	return rpcError(connect.CodeInvalidArgument, "invalid subscription set or credit")
}

func (n *Node) openSet(ctx context.Context, open *cluster.SubscribeManyOpen) (*subscriptionSet, error) {
	if open == nil || len(open.Subscriptions) == 0 || uint64(len(open.Subscriptions)) > math.MaxUint32 ||
		open.MaxInFlight == 0 || open.MaxInFlight > 4096 || open.MaxEvents == 0 || open.MaxEvents > 4096 ||
		open.MaxBytes == 0 || open.MaxBytes > 256<<20 || len(open.InitiallyParked) > len(open.Subscriptions) {
		return nil, badSet()
	}
	count := len(open.Subscriptions)
	s := &subscriptionSet{members: make([]setMember, count), notices: make(chan *subscriptionWaiter, count), live: count, free: setCost{open.MaxInFlight, open.MaxEvents, open.MaxBytes}}
	type key struct {
		partition subscriptionPartition
		group     string
	}
	seen := make(map[key]bool, count)
	for i, in := range open.Subscriptions {
		if !messaging.ValidSubscription(in) || in.StartOffset != nil || in.MaxInFlight > 1 ||
			in.Topic == nil || in.Target == nil || in.Target.ShardId <= catalogGroupID ||
			in.Target.RangeEpoch == 0 || in.Target.MembershipVersion == 0 || len(in.Target.ClusterIncarnation) == 0 ||
			in.MaxEvents > open.MaxEvents || in.MaxBytes > open.MaxBytes {
			return nil, badSet()
		}
		id, err := n.permitSpace(ctx, in.Topic.Keyspace, identity.CoordinatorRole)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(in.Target.ClusterIncarnation, n.cfg.Incarnation) {
			return nil, rpcError(connect.CodeAborted, "different cluster incarnation")
		}
		t, err := n.messageTopic(in.Target, in.Topic)
		if err != nil {
			return nil, messageFailure(err)
		}
		k := key{partitionOf(in.Topic), in.Group}
		if seen[k] {
			return nil, badSet()
		}
		seen[k] = true
		s.principal = id.ID
		s.members[i] = setMember{in: in, topic: t, dirty: true, waiter: subscriptionWaiter{
			shard: in.Target.ShardId, topic: in.Topic, group: in.Group, notices: s.notices, index: uint32(i),
		}}
	}
	for _, index := range open.InitiallyParked {
		if index >= uint32(count) || s.members[index].phase == setParked {
			return nil, badSet()
		}
		s.members[index].phase = setParked
	}
	return s, nil
}

func (s *subscriptionSet) command(cmd *cluster.SubscribeManyRequest) error {
	switch c := cmd.GetCommand().(type) {
	case *cluster.SubscribeManyRequest_Grant:
		q := c.Grant
		if q == nil || q.Index >= uint32(len(s.members)) {
			return badSet()
		}
		m := &s.members[q.Index]
		if m.phase != setOffered || q.NoticeId != m.notice || q.NoticeId == 0 || !m.reserve().fits(s.free) {
			return badSet()
		}
		s.free.debit(m.reserve())
		m.phase = setReading
		s.grants = append(s.grants, m)
	case *cluster.SubscribeManyRequest_Credit:
		q := c.Credit
		if q == nil || q.Index >= uint32(len(s.members)) {
			return badSet()
		}
		m := &s.members[q.Index]
		if m.phase != setHeld || q.FrameId == 0 || q.FrameId != m.seq {
			return badSet()
		}
		s.free.refund(m.cost)
		m.cost = setCost{}
		m.phase = setReady
		if q.Park {
			m.phase = setParked
		}
	case *cluster.SubscribeManyRequest_Resume:
		if c.Resume >= uint32(len(s.members)) || s.members[c.Resume].phase != setParked {
			return badSet()
		}
		s.members[c.Resume].resume()
	case *cluster.SubscribeManyRequest_Refresh:
		q := c.Refresh
		if q == nil || q.Index >= uint32(len(s.members)) || s.members[q.Index].phase != setFenced {
			return badSet()
		}
		s.members[q.Index].reopen(&q.ExpectedAssignmentEpoch)
	default:
		return badSet()
	}
	return nil
}

// One pending notice per member. A dirty edge racing the check stays
// latched until the next turn. No event or lease is read until Grant.
func (s *subscriptionSet) nextNotice(now int64) (*setMember, int64) {
	var next int64
	for j := range s.members {
		i := (s.cursor + j) % len(s.members)
		m := &s.members[i]
		if m.phase != setReady {
			continue
		}
		if !m.dirty && m.due > now {
			if next == 0 || m.due < next {
				next = m.due
			}
			continue
		}
		if m.epoch != 0 && m.lease <= now {
			m.resume()
		}
		m.dirty = false
		m.phase = setOffered
		m.notice++
		s.cursor = (i + 1) % len(s.members)
		return m, 0
	}
	return nil, next
}

type setRead struct {
	member *setMember
	result subscriptionRead
	err    error
}

func (s *subscriptionSet) finish(r setRead, now int64) *cluster.SubscribeManyResponse {
	m := r.member
	s.reading--
	s.free.refund(m.reserve())
	m.phase = setReady
	v := r.result
	reply := &cluster.SubscribeManyResponse{Index: m.waiter.index}
	reject := func(code connect.Code) *cluster.SubscribeManyResponse {
		if code == connect.CodeAborted {
			m.phase = setFenced
		} else {
			m.phase = setTerminal
			s.live--
		}
		reply.Code = uint32(code)
		return reply
	}
	if r.err != nil {
		code := connect.CodeOf(r.err)
		// A stale target requires regrouping at the Direct SDK. Do not send
		// topology details through the public Gateway.
		if code == connect.CodeFailedPrecondition || code == connect.CodeDeadlineExceeded {
			code = connect.CodeUnavailable
		}
		return reject(code)
	}
	if v.heldUntil != 0 {
		m.due = v.heldUntil
		return nil
	}
	d := v.delivery
	d.Incarnation = m.in.Target.ClusterIncarnation
	if d.OffsetExpired {
		m.phase = setTerminal
		s.live--
		reply.Delivery = d
		return reply
	}
	if now >= v.lease {
		return reject(connect.CodeUnavailable)
	}
	send := m.epoch == 0 || len(d.Events) > 0 || !v.outstanding && v.lease > m.lease
	m.due = v.lease
	if !v.outstanding {
		m.due -= messaging.AssignmentMillis / 2
	}
	m.in.StartOffset = nil
	m.in.ExpectedAssignmentEpoch = nil
	m.epoch, m.lease = v.epoch, v.lease
	m.dirty = m.dirty || v.more
	if !send {
		return nil
	}
	if m.seq == math.MaxUint64 {
		return reject(connect.CodeResourceExhausted)
	}
	actual := setCost{1, uint32(len(d.Events)), d.OutstandingBytes}
	if !actual.fits(m.reserve()) {
		return reject(connect.CodeInternal)
	}
	m.seq++
	if len(d.Events) > 0 {
		m.sent = v.frameEnd
	}
	m.phase, m.cost = setHeld, actual
	s.free.debit(actual)
	reply.Delivery, reply.FrameId = d, m.seq
	return reply
}

type setCommand struct {
	req *cluster.SubscribeManyRequest
	err error
}

// SubscribeMany multiplexes independent Group windows over one RPC. The
// owner loop alone changes flow credit and schedules work. A fixed number
// of helpers perform bounded quorum checks and never wait on an assignment.
func (n *Node) SubscribeMany(ctx context.Context, stream *setStream) error {
	writer, ok := ctx.Value(streamWriterKey{}).(*http.ResponseController)
	if !ok {
		return rpcError(connect.CodeInternal, "missing subscription deadline controller")
	}
	if _, err := permit(ctx, identity.CoordinatorRole); err != nil {
		return err
	}
	if !n.messages.admitSet() {
		return rpcError(connect.CodeResourceExhausted, "subscription stream limit")
	}
	var registered []setMember
	var staged subscriptionUsage
	defer func() { n.messages.removeSet(registered, staged) }()
	if err := writer.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	open := new(cluster.SubscribeManyOpen)
	for {
		req, err := stream.Receive()
		if err != nil {
			return err
		}
		page := req.GetOpen()
		if page == nil || len(page.Subscriptions) == 0 || len(page.Subscriptions) > maxSetMembers || len(page.InitiallyParked) > len(page.Subscriptions) ||
			uint64(len(open.Subscriptions))+uint64(len(page.Subscriptions)) > math.MaxUint32 ||
			page.MaxBytes == 0 || page.MaxBytes > 256<<20 || page.MaxInFlight == 0 || page.MaxInFlight > 4096 || page.MaxEvents == 0 || page.MaxEvents > 4096 {
			return badSet()
		}
		base := uint32(len(open.Subscriptions))
		var payload uint32
		if base == 0 {
			open.MaxEvents, open.MaxBytes, open.MaxInFlight = page.MaxEvents, page.MaxBytes, page.MaxInFlight
			payload = page.MaxBytes
		} else if page.MaxEvents != open.MaxEvents || page.MaxBytes != open.MaxBytes || page.MaxInFlight != open.MaxInFlight {
			return badSet()
		}
		charge, allowed := n.messages.stage(len(page.Subscriptions), payload)
		if !allowed {
			return rpcError(connect.CodeResourceExhausted, "subscription member or byte budget")
		}
		staged.members += charge.members
		staged.bytes += charge.bytes
		for _, i := range page.InitiallyParked {
			if i >= uint32(len(page.Subscriptions)) {
				return badSet()
			}
			open.InitiallyParked = append(open.InitiallyParked, base+i)
		}
		open.Subscriptions = append(open.Subscriptions, page.Subscriptions...)
		if !page.More {
			break
		}
	}
	if err := writer.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	s, err := n.openSet(ctx, open)
	if err != nil {
		return err
	}
	n.messages.attachSet(s.members)
	registered = s.members
	return s.run(ctx, n, writer, stream)
}

func (s *subscriptionSet) run(parent context.Context, n *Node, writer *http.ResponseController, stream *setStream) error {
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	commands := make(chan setCommand)
	jobs := make(chan *setMember, setChecks)
	results := make(chan setRead, setChecks)
	defer func() {
		cancel()
		// Interrupt a read blocked on a peer that sent an invalid command.
		_ = writer.SetReadDeadline(time.Now())
		wg.Wait()
	}()
	wg.Go(func() {
		for {
			cmd, err := stream.Receive()
			select {
			case commands <- setCommand{cmd, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	})
	for range setChecks {
		wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case m := <-jobs:
					if ctx.Err() != nil {
						return
					}
					v, err := n.checkSubscription(ctx, &m.waiter, m.in, m.topic, s.principal, m.epoch, m.sent)
					// At most setChecks jobs can be outstanding, including these results.
					results <- setRead{m, v, err}
				}
			}
		})
	}
	send := func(frame *cluster.SubscribeManyResponse, lease int64) error {
		deadline := time.Now().Add(5 * time.Second)
		if frame.FrameId != 0 && lease < deadline.UnixMilli() {
			deadline = time.UnixMilli(lease)
		}
		if err := writer.SetWriteDeadline(deadline); err != nil {
			return err
		}
		if err := stream.Send(frame); err != nil {
			return err
		}
		return writer.SetWriteDeadline(time.Time{})
	}
	if err := send(&cluster.SubscribeManyResponse{Attached: true}, 0); err != nil {
		return err
	}
	immediate := make(chan time.Time)
	close(immediate)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for s.live > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		for len(s.grants) > 0 && s.reading < setChecks {
			m := s.grants[0]
			s.grants = s.grants[1:]
			if m.epoch != 0 && m.lease <= time.Now().UnixMilli() {
				m.resume()
				m.phase = setReading
				m.dirty = false
			}
			s.reading++
			jobs <- m
		}
		m, due := s.nextNotice(time.Now().UnixMilli())
		if m != nil {
			if m.notice == 0 {
				return rpcError(connect.CodeResourceExhausted, "notice sequence exhausted")
			}
			if err := send(&cluster.SubscribeManyResponse{Index: m.waiter.index, NoticeId: m.notice}, 0); err != nil {
				return err
			}
		}
		var timeout <-chan time.Time
		if m != nil {
			timeout = immediate
		} else if due != 0 {
			timer.Reset(time.Until(time.UnixMilli(due)))
			timeout = timer.C
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout:
		case w := <-s.notices:
			n.messages.consumed(w)
			s.members[w.index].dirty = true
		case cmd := <-commands:
			if errors.Is(cmd.err, io.EOF) {
				return nil
			}
			if cmd.err != nil {
				return cmd.err
			}
			if err := s.command(cmd.req); err != nil {
				return err
			}
		case r := <-results:
			frame := s.finish(r, time.Now().UnixMilli())
			if frame == nil {
				frame = &cluster.SubscribeManyResponse{Index: r.member.waiter.index, NoticeId: r.member.notice, Idle: true}
			}
			if err := send(frame, r.member.lease); err != nil {
				return err
			}
		}
	}
	return nil
}
