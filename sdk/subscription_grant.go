package sdk

import (
	"context"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

// The sole set owner reserves a complete window before sending a Grant.
// Notices and parked members occupy metadata only. A callback keeps its
// actual charge across transport loss, even if its physical route changes.
type grantPool struct {
	free    SubscriptionLimits
	cursor  int
	pending int
}

func (l *SubscriptionLimits) charge(v SubscriptionLimits) {
	l.MaxEvents -= v.MaxEvents
	l.MaxBytes -= v.MaxBytes
	l.MaxInFlight -= v.MaxInFlight
}
func (l *SubscriptionLimits) refund(v SubscriptionLimits) {
	l.MaxEvents += v.MaxEvents
	l.MaxBytes += v.MaxBytes
	l.MaxInFlight += v.MaxInFlight
}
func (m *memberState) window() SubscriptionLimits {
	return SubscriptionLimits{m.MaxEvents, m.MaxBytes, 1}
}

func (p *grantPool) grant(m *memberState, attached bool) bool {
	if !attached || m.pending == 0 || m.held != 0 || m.parked || m.terminal || m.grant != 0 ||
		p.free.MaxInFlight == 0 || p.free.MaxEvents < m.MaxEvents || p.free.MaxBytes < m.MaxBytes {
		return false
	}
	p.free.charge(m.window())
	m.grant, m.pending = m.pending, 0
	p.pending--
	return true
}

func (p *grantPool) dispatch(entries []memberState, owners []memberRoute) error {
	if p.pending == 0 || p.free.MaxInFlight == 0 {
		return nil
	}
	start := p.cursor
	for j := range entries {
		i := (start + j) % len(entries)
		m, owner := &entries[i], owners[i]
		if !p.grant(m, owner.route != nil && owner.route.attached) {
			continue
		}
		select {
		case owner.route.commands <- setCommand{owner.local, grantMember, m.grant}:
		default:
			return badFrame()
		}
		p.cursor = (i + 1) % len(entries)
		if p.pending == 0 || p.free.MaxInFlight == 0 {
			break
		}
	}
	return nil
}

func (p *grantPool) arrive(s *SubscriptionSet, r *setRoute, entries []memberState, f *cluster.SubscribeManyResponse) error {
	if f == nil || f.Index >= uint32(len(r.members)) {
		return badFrame()
	}
	control := f.Code == 0 && f.FrameId == 0 && f.Delivery == nil
	if f.Attached {
		if !control || f.Idle || f.NoticeId != 0 || f.Index != 0 || r.attached {
			return badFrame()
		}
		r.attached = true
		return nil
	}
	if !r.attached {
		return badFrame()
	}
	m := &entries[r.members[f.Index]]
	if f.NoticeId != 0 && !f.Idle {
		if !control {
			return badFrame()
		}
		if f.NoticeId <= m.notice {
			return nil
		} // repeated control, never a second grant
		if m.held != 0 || m.parked || m.terminal || m.pending != 0 || m.grant != 0 || f.NoticeId != m.notice+1 {
			return badFrame()
		}
		m.notice, m.pending = f.NoticeId, f.NoticeId
		p.pending++
		return nil
	}
	if m.grant == 0 {
		return badFrame()
	}
	if f.Idle {
		if !control || f.NoticeId != m.grant {
			return badFrame()
		}
	} else {
		if f.NoticeId != 0 {
			return badFrame()
		}
		if err := s.accept(r, entries, f); err != nil {
			return err
		}
	}
	p.free.refund(m.window())
	m.grant = 0
	if m.held != 0 {
		p.free.charge(m.cost)
	}
	return nil
}

type retryPlan struct {
	indexes []int
	routes  []*setRoute
	err     error
}

// Replan only lost routes, away from the reader. The immutable selection
// uses local indexes during planning. The owner restores global indexes
// and uses the latest pins and park state before starting the new wire.
func planLost(ctx context.Context, b setBackend, entries []memberState, owners []memberRoute, timeout time.Duration, ready chan<- retryPlan) func() {
	var indexes []int
	var selected []memberState
	for i, m := range entries {
		if !m.terminal && owners[i].route == nil {
			indexes = append(indexes, i)
			selected = append(selected, m)
		}
	}
	child, cancel := context.WithTimeout(ctx, timeout)
	done := make(chan struct{})
	go func() {
		defer close(done)
		routes, err := b.setRoutes(child, selected, true)
		select {
		case ready <- retryPlan{indexes, routes, err}:
		case <-ctx.Done():
		}
	}()
	return func() { cancel(); <-done }
}

func (s *SubscriptionSet) directRound(b setBackend, routes []*setRoute, entries []memberState, limits SubscriptionLimits, timeout time.Duration) error {
	ctx, cancel := context.WithCancel(s.ctx)
	in := make(chan setFrame)
	owners := make([]memberRoute, len(entries))
	active := make(map[*setRoute]bool)
	grants := grantPool{free: limits}
	for i := range entries {
		m := &entries[i]
		m.pending, m.notice, m.grant = 0, 0, 0
		if m.held != 0 {
			grants.free.charge(m.cost)
		}
	}
	start := func(r *setRoute) {
		r.limits = limits
		for local, i := range r.members {
			entries[i].sequence = 0
			owners[i] = memberRoute{r, local}
		}
		active[r] = true
		child, stop := context.WithCancel(ctx)
		r.cancel = stop
		r.start(child, &r.joined, r.pipe(child, entries), in)
	}
	stop := func(r *setRoute) {
		r.cancel()
		r.joined.Wait()
		delete(active, r)
		for _, i := range r.members {
			m := &entries[i]
			if m.grant != 0 {
				grants.free.refund(m.window())
			}
			if m.pending != 0 {
				grants.pending--
			}
			m.notice, m.pending, m.grant = 0, 0, 0
			owners[i] = memberRoute{}
		}
	}
	plans := make(chan retryPlan)
	var join func()
	var retry <-chan time.Time
	delay := 50 * time.Millisecond
	defer func() {
		cancel()
		if join != nil {
			join()
		}
		for r := range active {
			stop(r)
		}
	}()
	for _, r := range routes {
		start(r)
	}
	staged := len(routes)
	activated := false
	needPlan := false
	for {
		if !activated && staged == 0 {
			activated = true
		}
		if activated {
			if err := grants.dispatch(entries, owners); err != nil {
				return err
			}
		}
		if needPlan && retry == nil && join == nil {
			retry = time.After(delay)
			delay = min(2*time.Second, 2*delay)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-retry:
			retry = nil
			needPlan = false
			join = planLost(ctx, b, entries, owners, timeout, plans)
		case plan := <-plans:
			join()
			join = nil
			if plan.err != nil {
				if !temporaryDelivery(plan.err) {
					return plan.err
				}
				needPlan = true
				continue
			}
			for _, r := range plan.routes {
				for j, i := range r.members {
					r.members[j] = plan.indexes[i]
				}
				// A move onto an existing destination replaces both connections
				// with one. Park every held member before replay is possible.
				for old := range active {
					if old.direct != r.direct {
						continue
					}
					stop(old)
					for j, i := range old.members {
						if !entries[i].terminal {
							r.members = append(r.members, i)
							r.targets = append(r.targets, old.targets[j])
						}
					}
					break
				}
				start(r)
			}
		case c := <-s.commands:
			m := &entries[c.index]
			if c.kind == releaseCredit || c.kind == parkCredit {
				if m.held != c.value || m.held == 0 {
					return badFrame()
				}
				grants.free.refund(m.cost)
			}
			owner := owners[c.index]
			if err := applyCommand(entries, c, owner); err != nil {
				return err
			}
			if owner.route == nil && c.kind == refreshMember {
				needPlan = true
			}
		case f := <-in:
			r := f.route
			err := f.err
			if err == nil {
				was := r.attached
				err = grants.arrive(s, r, entries, f.response)
				if !was && r.attached {
					if !activated {
						staged--
					}
					delay = 50 * time.Millisecond
				}
			}
			if err == nil {
				continue
			}
			if !activated || !temporaryDelivery(err) {
				return err
			}
			stop(r)
			needPlan = true
		}
	}
}
