package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"sync"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
	"google.golang.org/protobuf/proto"
)

type setFrame struct {
	route    *setRoute
	response *cluster.SubscribeManyResponse
	err      error
}

type memberRoute struct {
	route *setRoute
	local int
}

// Each physical stream owns one writer and one reader. Neither waits on
// another Store's transport. Both are joined before a route can be replaced.
func (r *setRoute) start(ctx context.Context, wg *sync.WaitGroup, pipe setPipe, in chan<- setFrame) {
	report := func(frame *cluster.SubscribeManyResponse, err error) bool {
		select {
		case <-ctx.Done():
			return false
		case in <- setFrame{r, frame, err}:
			return err == nil
		}
	}
	r.commands = make(chan setCommand, 2*len(r.members))
	wg.Go(func() {
		defer pipe.closeRequest()
		if err := pipe.open(); err != nil {
			// EOF on Send means the status is available to the reader.
			if !errors.Is(err, io.EOF) {
				report(nil, err)
			}
			return
		}
		for {
			select {
			case <-ctx.Done():
				return
			case cmd := <-r.commands:
				if err := pipe.send(cmd); err != nil {
					if !errors.Is(err, io.EOF) {
						report(nil, err)
					}
					return
				}
			}
		}
	})
	wg.Go(func() {
		defer pipe.closeResponse()
		for report(pipe.receive()) {
		}
	})
}

func badFrame() error {
	return connect.NewError(connect.CodeDataLoss, errors.New("invalid SubscribeMany frame"))
}

func (s *SubscriptionSet) accept(r *setRoute, entries []memberState, f *cluster.SubscribeManyResponse) error {
	if f == nil || f.Index >= uint32(len(r.members)) {
		return badFrame()
	}
	index := r.members[f.Index]
	m := &entries[index]
	if m.held != 0 || m.terminal || m.parked {
		return badFrame()
	}
	frame := &MemberDelivery{Index: index, Delivery: f.Delivery}
	if f.Code != 0 {
		if f.Delivery != nil || f.FrameId != 0 || f.Code > uint32(connect.CodeUnauthenticated) {
			return badFrame()
		}
		code := connect.Code(f.Code)
		if code == connect.CodeUnavailable {
			return connect.NewError(code, errors.New("subscription route lost"))
		}
		m.terminal = true
		frame.Err = memberError(code)
	} else {
		d := f.Delivery
		if d == nil {
			return badFrame()
		}
		if len(d.Incarnation) == 0 && r.gateway == nil {
			d.Incarnation = bytes.Clone(m.Subscription.ClusterIncarnation)
		}
		if !bytes.Equal(d.Incarnation, m.Subscription.ClusterIncarnation) {
			return connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
		}
		if d.OffsetExpired {
			if f.FrameId != 0 || len(d.Events) != 0 || d.AssignmentEpoch != 0 {
				return badFrame()
			}
			m.terminal = true
			frame.Err = publicError(connect.NewError(connect.CodeOutOfRange, ErrOffsetExpired))
		} else {
			var size uint64
			for _, e := range d.Events {
				size += uint64(proto.Size(e))
			}
			n := uint32(len(d.Events))
			if d.AssignmentEpoch == 0 || f.FrameId == 0 || f.FrameId != m.sequence+1 ||
				n > m.MaxEvents || size > uint64(m.MaxBytes) || uint32(size) != d.OutstandingBytes ||
				r.used.MaxEvents+n > r.limits.MaxEvents || r.used.MaxBytes+d.OutstandingBytes > r.limits.MaxBytes ||
				r.used.MaxInFlight >= r.limits.MaxInFlight {
				return badFrame()
			}
			r.used.MaxEvents += n
			r.used.MaxBytes += d.OutstandingBytes
			r.used.MaxInFlight++
			m.cost = SubscriptionLimits{n, d.OutstandingBytes, 1}
			m.held, m.sequence = f.FrameId, f.FrameId
			// Update the pin alone. A waiting member must still be able to
			// await handoff after reconnect and an explicit Refresh.
			epoch := d.AssignmentEpoch
			m.Subscription.ExpectedAssignmentEpoch = &epoch
			frame.give = s.credit(index, f.FrameId)
		}
	}
	select {
	case s.frames <- frame:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

// applyCommand is run by the sole owner of the membership table. Commands
// returned during reconnect update local state without touching a dead wire.
func applyCommand(entries []memberState, c setCommand, owner memberRoute) error {
	m := &entries[c.index]
	r := owner.route
	switch c.kind {
	case resumeMember:
		m.parked = false
	case refreshMember:
		m.terminal = false
		epoch := c.value
		m.Subscription.ExpectedAssignmentEpoch = &epoch

	default:
		if m.held == 0 || m.held != c.value {
			return badFrame()
		}
		if r != nil && m.sequence == 0 {
			// The outstanding ID belongs to the old stream. Its replacement
			// opened parked, with this frame deducted from its initial budget.
			m.held = 0
			m.parked = c.kind == parkCredit
			if m.parked {
				return nil
			}
			c.kind = resumeMember
		} else if r != nil {
			r.used.MaxEvents -= m.cost.MaxEvents
			r.used.MaxBytes -= m.cost.MaxBytes
			r.used.MaxInFlight--
		}
		m.held = 0
		m.parked = c.kind == parkCredit
	}
	if r != nil {
		c.index = owner.local
		// At most one credit and one resume per member can precede a reply.
		select {
		case r.commands <- c:
		default:
			return badFrame()
		}
	}
	return nil
}

var errSetReplan = errors.New("previously suspended member refreshed")

func (s *SubscriptionSet) round(routes []*setRoute, entries []memberState) error {
	ctx, cancel := context.WithCancel(s.ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	in := make(chan setFrame)
	owners := make([]memberRoute, len(entries))
	for _, r := range routes {
		for j, i := range r.members {
			entries[i].sequence = 0
			owners[i] = memberRoute{r, j}
		}
		r.start(ctx, &workers, r.pipe(ctx, entries), in)
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case f := <-in:
			if f.err != nil {
				return f.err
			}
			if err := s.accept(f.route, entries, f.response); err != nil {
				return err
			}
		case c := <-s.commands:
			owner := owners[c.index]
			if err := applyCommand(entries, c, owner); err != nil {
				return err
			}
			if owner.route == nil {
				return errSetReplan
			}
		}
	}
}

func (s *SubscriptionSet) runSet(b setBackend, entries []memberState, limits SubscriptionLimits, timeout time.Duration) error {
	backoff := 50 * time.Millisecond
	refresh := false
	for {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		attempt, cancel := context.WithTimeout(s.ctx, timeout)
		routes, err := b.setRoutes(attempt, entries, refresh)
		cancel()
		var preferred uint64
		gateway, isGateway := b.(*gatewayBackend)
		if isGateway {
			preferred = gateway.transport.preferred.Load()
		}
		if err == nil {
			if !allocateRoutes(routes, entries, limits) {
				return invalidRequest("SubscribeMany limits cannot cover all Store routes")
			}
			// Old, unreturned deliveries keep their charges. Open their members
			// parked and let other members make progress on the remaining
			// budget. Wait only if even one full frame per route cannot fit.
			free := limits
			for _, m := range entries {
				if m.held != 0 {
					free.MaxEvents -= m.cost.MaxEvents
					free.MaxBytes -= m.cost.MaxBytes
					free.MaxInFlight--
				}
			}
			if free != limits && !allocateRoutes(routes, entries, free) {
				select {
				case <-s.ctx.Done():
					return s.ctx.Err()
				case c := <-s.commands:
					if err := applyCommand(entries, c, memberRoute{}); err != nil {
						return err
					}
				}
				refresh = false
				continue
			}
			start := time.Now()
			err = s.round(routes, entries)
			if time.Since(start) > 2*time.Second {
				backoff = 50 * time.Millisecond
			}
		}
		if s.ctx.Err() != nil {
			return s.ctx.Err()
		}
		if !errors.Is(err, errSetReplan) {
			if !temporaryDelivery(err) {
				return err
			}
			if isGateway && len(gateway.transport.hosts) > 1 {
				gateway.transport.preferred.CompareAndSwap(preferred, preferred+1)
			}
			refresh = true
			select {
			case <-s.ctx.Done():
				return s.ctx.Err()
			case <-time.After(backoff/2 + rand.N(backoff/2)):
			}
			backoff = min(2*time.Second, backoff*2)
		}
		// Apply any already returned credit before sizing replacement routes.
		for n := len(s.commands); n > 0; n-- {
			if err := applyCommand(entries, <-s.commands, memberRoute{}); err != nil {
				return err
			}
		}
	}
}
