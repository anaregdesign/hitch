package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// AssignmentSnapshot replaces the entire last allocation. Assigned contains
// indexes into the input, in order. Revision is local to this watch. Neither
// this observation nor this revision authorizes an ACK or a lease acquisition.
type AssignmentSnapshot struct {
	Assigned []int
	Revision uint64
}

// AssignmentWatch has one reader. Close interrupts a blocked Receive.
type AssignmentWatch struct {
	cancel    context.CancelFunc
	snapshots chan *AssignmentSnapshot
	done      chan struct{}
	err       error
}

// WatchAssignments subscribes to authorization changes for the given
// positions. Start delivery only after checking the current pin. On loss
// of a route, an empty allocation revokes the local view until resnapshot.
func (c *Client) WatchAssignments(ctx context.Context, p []AssignmentPosition) (*AssignmentWatch, error) {
	return c.watchAssignments(ctx, p, 0)
}

func (c *Client) watchAssignments(ctx context.Context, p []AssignmentPosition, revision uint64) (*AssignmentWatch, error) {
	if c == nil || c.backend == nil || len(p) == 0 || revision == math.MaxUint64 {
		return nil, invalidRequest("assignment watch requires positions and revision space")
	}
	planner, ok := c.backend.(assignmentPlanner)
	if !ok {
		return nil, invalidRequest("assignment watch unavailable")
	}
	type id struct {
		key, topic, group string
		partition         uint32
	}
	seen := make(map[id]bool, len(p))
	var pin []byte
	for _, a := range p {
		s := a.Subscription
		k := id{a.Keyspace, s.TopicID, s.Group, s.Partition}
		if seen[k] || !ValidKeyspace(k.key) || !ValidKeyspace(k.topic) || !ValidKeyspace(k.group) || !ValidKeyspace(s.Consumer) || len(s.ClusterIncarnation) > 64 {
			return nil, invalidRequest("invalid or duplicate watch position")
		}
		seen[k] = true
		if len(s.ClusterIncarnation) > 0 {
			if pin != nil && !bytes.Equal(pin, s.ClusterIncarnation) {
				return nil, invalidRequest("watch spans cluster incarnations")
			}
			pin = s.ClusterIncarnation
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	positions := append([]AssignmentPosition(nil), p...)
	pin = bytes.Clone(pin)
	for i := range positions {
		positions[i].Subscription.ClusterIncarnation = pin
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.streams, cancel)
	w := &AssignmentWatch{cancel: cancel, done: make(chan struct{}), snapshots: make(chan *AssignmentSnapshot, 1)}
	go func() {
		defer close(w.done)
		defer stop()
		defer cancel()
		w.err = w.run(ctx, c, planner, positions, revision)
	}()
	return w, nil
}

func (w *AssignmentWatch) Receive() (*AssignmentSnapshot, error) {
	select {
	case <-w.done:
		return nil, w.err
	default:
	}
	select {
	case <-w.done:
		return nil, w.err
	case s := <-w.snapshots:
		return s, nil
	}
}
func (w *AssignmentWatch) Close() error { w.cancel(); <-w.done; return nil }

const (
	watchPageMembers = 16384
	watchPageBytes   = 4 << 20
)

type watchPage struct {
	indices []int
	direct  *cluster.WatchAssignmentsRequest
	gateway *messaging.WatchAssignmentsRequest
	route   *assignmentChunk
	size    int
}

func watchPages(chunks []assignmentChunk, p []AssignmentPosition, revision uint64) []*watchPage {
	var pages []*watchPage
	var page *watchPage
	for i := range chunks {
		chunk := &chunks[i]
		for j, index := range chunk.indices {
			consumer := p[index].Subscription.Consumer
			var request proto.Message
			if chunk.client != nil {
				request = chunk.request.(*cluster.InspectManyRequest).Items[j]
			} else {
				request = chunk.request.(*messaging.InspectManyRequest).Items[j]
			}
			size := 2 + protowire.SizeBytes(proto.Size(request)) + protowire.SizeBytes(len(consumer))
			if page == nil || chunk.client != page.route.client || len(page.indices) == watchPageMembers || size > watchPageBytes-page.size {
				page = &watchPage{route: chunk, size: 11}
				pages = append(pages, page)
				if chunk.client != nil {
					page.direct = &cluster.WatchAssignmentsRequest{ResumeRevision: revision}
				} else {
					page.gateway = &messaging.WatchAssignmentsRequest{ResumeRevision: revision}
				}
			}
			page.indices = append(page.indices, index)
			page.size += size
			if page.direct != nil {
				page.direct.Items = append(page.direct.Items, request.(*cluster.InspectRequest))
				page.direct.Consumers = append(page.direct.Consumers, consumer)
			} else {
				page.gateway.Items = append(page.gateway.Items, request.(*messaging.InspectRequest))
				page.gateway.Consumers = append(page.gateway.Consumers, consumer)
			}
		}
	}
	return pages
}

type assignmentUpdate struct {
	page  int
	frame *cluster.WatchAssignmentsResponse
	err   error
}

func (p *watchPage) read(ctx context.Context, i int, ch chan<- assignmentUpdate) {
	send := func(r *cluster.WatchAssignmentsResponse, err error) bool {
		select {
		case <-ctx.Done():
			return false
		case ch <- assignmentUpdate{i, r, err}:
			return true
		}
	}
	var stream *connect.ServerStreamForClient[cluster.WatchAssignmentsResponse]
	var err error
	if p.direct != nil {
		stream, err = p.route.client.WatchAssignments(ctx, connect.NewRequest(p.direct))
	} else {
		stream, err = p.route.gateway.assignmentWatches.WatchAssignments(ctx, connect.NewRequest(p.gateway))
	}
	if err != nil {
		send(nil, err)
		return
	}
	defer stream.Close()
	for stream.Receive() {
		if !send(stream.Msg(), nil) {
			return
		}
	}
	if err = stream.Err(); err == nil {
		err = io.EOF
	}
	send(nil, err)
}

var watchGap = connect.NewError(connect.CodeUnavailable, errors.New("incomplete assignment stream"))

func (w *AssignmentWatch) emit(current []bool, revision *uint64) error {
	if *revision == math.MaxUint64 {
		return connect.NewError(connect.CodeOutOfRange, errors.New("watch revision exhausted"))
	}
	*revision++
	snap := &AssignmentSnapshot{Revision: *revision}
	for i, assigned := range current {
		if assigned {
			snap.Assigned = append(snap.Assigned, i)
		}
	}
	// Each value is a complete replacement. Retain only the latest when
	// the consumer is draining its previous subscription.
	select {
	case <-w.snapshots:
	default:
	}
	w.snapshots <- snap
	return nil
}

func (w *AssignmentWatch) session(ctx context.Context, pages []*watchPage, n int, revision *uint64) error {
	if len(pages) == 0 {
		return badAssignmentResult()
	}
	ctx, cancel := context.WithCancel(ctx)
	updates := make(chan assignmentUpdate)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	latest := make([]uint64, len(pages))
	initial := *revision
	left := len(pages)
	current := make([]bool, n)
	for i, page := range pages {
		latest[i] = initial
		wg.Go(func() { page.read(ctx, i, updates) })
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case v := <-updates:
			if v.err != nil {
				return v.err
			}
			prev := latest[v.page]
			if v.frame == nil || v.frame.Revision == 0 {
				return badAssignmentResult()
			}
			if v.frame.Revision != prev+1 {
				return watchGap
			}
			if prev == initial {
				left--
			}
			latest[v.page] = v.frame.Revision
			indices := pages[v.page].indices
			for _, k := range indices {
				current[k] = false
			}
			for j, k := range v.frame.Assigned {
				if uint64(k) >= uint64(len(indices)) || j > 0 && v.frame.Assigned[j-1] >= k {
					return badAssignmentResult()
				}
				current[indices[k]] = true
			}
			if left == 0 {
				if err := w.emit(current, revision); err != nil {
					return err
				}
			}
		}
	}
}

func (w *AssignmentWatch) run(ctx context.Context, c *Client, b assignmentPlanner, p []AssignmentPosition, revision uint64) error {
	ids := make([]int, len(p))
	for i := range p {
		ids[i] = i
	}
	delay := 100 * time.Millisecond
	refresh := false
	for {
		attempt, stop := context.WithTimeout(ctx, c.operationTimeout)
		var err error
		// Pin a bootstrap caller on the first successful read. Never resnapshot
		// into an unrelated restored cluster, even after a gateway reconnect.
		if len(p[0].Subscription.ClusterIncarnation) == 0 {
			a := p[0]
			var state *ClusterInspectResponse
			state, err = inspectGroup(attempt, c.backend, c.operationTimeout, assignmentTopic(a), a.Subscription.Group, nil)
			if err == nil {
				for i := range p {
					p[i].Subscription.ClusterIncarnation = state.Incarnation
				}
			}
		}
		var chunks []assignmentChunk
		if err == nil {
			outcomes := make([]AssignmentResult, len(p))
			chunks = b.assignmentPlan(attempt, p, ids, outcomes, false, refresh)
			for _, r := range outcomes {
				if r.Err != nil {
					err = r.Err
					break
				}
			}
		}
		stop()
		before := revision
		if err == nil {
			err = w.session(ctx, watchPages(chunks, p, revision), len(p), &revision)
		}
		if ctx.Err() != nil {
			return normalizeError(ctx.Err())
		}
		if !errors.Is(err, io.EOF) && connect.CodeOf(err) != connect.CodeUnavailable && connect.CodeOf(err) != connect.CodeResourceExhausted && !errors.Is(err, context.DeadlineExceeded) {
			return normalizeError(err)
		}
		if revision != before {
			if err := w.emit(nil, &revision); err != nil {
				return normalizeError(err)
			}
			delay = 100 * time.Millisecond
		}
		refresh = true
		select {
		case <-ctx.Done():
			return normalizeError(ctx.Err())
		case <-time.After(delay):
		}
		delay = min(3*time.Second, delay*2)
	}
}
