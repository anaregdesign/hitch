package node

import (
	"bytes"
	"context"
	"errors"
	"sync"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

// Staging is bounded and disposable. Only a validated, complete request
// enters consensus. Restart a paged upload at zero after losing leadership.
type topicAdmin struct {
	mu     sync.Mutex
	staged *cluster.ChangeTopicRequest
	actor  string
}

func (a *topicAdmin) page(actor string, q *cluster.ChangeTopicRequest) (*cluster.ChangeTopicRequest, error) {
	if len(q.Definition) > topicPage || int(q.Offset)+len(q.Definition) > messaging.MaxDefinitionBytes ||
		q.Offset%topicPage != 0 || q.More && len(q.Definition) != topicPage || q.Delete && (q.More || len(q.Definition) != 0 || q.Offset != 0) {
		return nil, messaging.ErrInvalid
	}
	v := proto.CloneOf(q)
	v.Offset = 0
	v.Definition = nil
	v.More = false
	if q.Offset == 0 {
		a.staged = v
		a.actor = actor
	} else {
		if a.actor != actor || a.staged == nil || len(a.staged.Definition) != int(q.Offset) {
			return nil, messaging.ErrFenced
		}
		b := a.staged.Definition
		a.staged.Definition = nil
		match := proto.Equal(a.staged, v)
		a.staged.Definition = b
		if !match {
			return nil, messaging.ErrFenced
		}
	}
	a.staged.Definition = append(a.staged.Definition, q.Definition...)
	if q.More {
		return nil, nil
	}
	complete := a.staged
	a.staged = nil
	return complete, nil
}

func (n *Node) validateGrants(q *cluster.ChangeTopicRequest) error {
	if q.Delete {
		return nil
	}
	t, err := (messaging.Entry{Definition: q.Definition, Revision: q.ExpectedRevision + 1}).Decode(n.cfg.Messaging)
	if err != nil || t == nil {
		return messaging.ErrInvalid
	}
	check := func(grant []string) error {
		seen := make(map[string]bool, len(grant))
		for _, id := range grant {
			if seen[id] {
				return messaging.ErrInvalid
			}
			if !n.cfg.KeyspaceGrants.Allows(identity.Identity{Role: identity.CoordinatorRole, ID: id}, q.Keyspace) {
				return messaging.ErrDenied
			}
			seen[id] = true
		}
		return nil
	}
	if err := check(t.Publishers); err != nil {
		return err
	}
	for _, grant := range t.Groups {
		if err := check(grant); err != nil {
			return err
		}
	}
	return nil
}

// ChangeTopic coordinates a serial decision, never an ordinary ACK. A
// coordinator crash cannot unfreeze a shard. Retry with the same request
// to replay each idempotent barrier at the new leader.
func (n *Node) ChangeTopic(ctx context.Context, req *connect.Request[cluster.ChangeTopicRequest]) (*connect.Response[cluster.ChangeTopicResponse], error) {
	id, err := n.permitSpace(ctx, req.Msg.Keyspace, identity.OperatorRole)
	if err != nil {
		return nil, err
	}
	if n.cfg.Messaging == nil || n.cfg.RestoreBackupDir != "" {
		return nil, rpcError(connect.CodeFailedPrecondition, "messaging disabled")
	}
	if !bytes.Equal(req.Msg.Incarnation, n.cfg.Incarnation) {
		return nil, messageFailure(messaging.ErrFenced)
	}
	local := n.localReplica(catalogGroupID)
	if local == nil || n.isShuttingDown() || !local.raft.IsLeader() {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	if !n.topicAdmin.mu.TryLock() {
		return nil, rpcError(connect.CodeUnavailable, "another Topic change is running")
	}
	defer n.topicAdmin.mu.Unlock()
	term, err := local.raft.QuorumLeaderTerm(ctx)
	if err != nil {
		return nil, proposalError(err)
	}
	q, err := n.topicAdmin.page(id.ID, req.Msg)
	if err != nil {
		return nil, messageFailure(err)
	}
	out := connect.NewResponse(new(cluster.ChangeTopicResponse))
	if q == nil {
		return out, nil
	}
	registry := n.catalog.Topics()
	finish := func(accepted bool) (*connect.Response[cluster.ChangeTopicResponse], error) {
		if !accepted {
			return nil, rpcError(connect.CodeFailedPrecondition, "Topic retains obligations or exceeds proposed capacity")
		}
		out.Msg.Complete = true
		out.Msg.Revision = q.ExpectedRevision + 1
		return out, nil
	}
	if rec, ok, err := registry.Completed(q); err != nil {
		return nil, messageFailure(err)
	} else if ok {
		return finish(rec.Accepted)
	}
	if registry.Pending == nil {
		if err := n.validateGrants(q); err != nil {
			return nil, messageFailure(err)
		}
	}
	serial := registry.Serial + 1
	decide := func(phase string) error {
		b, err := catalog.TopicCommand(&cluster.InstallTopicRequest{Change: q, Revision: serial, Phase: phase})
		if err != nil {
			return messageFailure(err)
		}
		outcome, err := local.raft.ProposeIfTerm(ctx, term, b)
		if err != nil {
			return proposalError(err)
		}
		if err := catalog.TopicOutcome(outcome); errors.Is(err, catalog.ErrBusy) {
			return rpcError(connect.CodeUnavailable, "finish topology or backup first")
		} else {
			return messageFailure(err)
		}
	}
	if err := decide("fence"); err != nil {
		return nil, err
	}
	phase := n.catalog.Topics().Decision
	routes := n.catalog.Routes()
	install := func(action string) (bool, error) {
		for _, route := range routes {
			if !local.raft.StillLeader(term) {
				return false, rpcError(connect.CodeUnavailable, "catalog leader changed")
			}
			ready, err := n.sendTopic(ctx, route, q, serial, action)
			if err != nil || !ready {
				return false, err
			}
		}
		return true, nil
	}
	if phase == "" {
		for _, action := range []string{"fence", "drain", "seal"} {
			ready, err := install(action)
			if err != nil {
				return nil, err
			}
			if !ready {
				if action == "drain" {
					return out, nil
				}
				phase = "cancel"
				break
			}
		}
		if phase == "" {
			phase = "activate"
		}
		if err := decide(phase); err != nil {
			return nil, err
		}
	}
	ready, err := install(phase)
	if err != nil {
		return nil, err
	}
	if !ready {
		return nil, rpcError(connect.CodeUnavailable, "Topic decision waiting for a shard")
	}
	if err := decide("finish"); err != nil {
		return nil, err
	}
	return finish(phase == "activate")
}
func (n *Node) sendTopic(ctx context.Context, route *cluster.ShardRoute, q *cluster.ChangeTopicRequest, serial uint64, phase string) (bool, error) {
	if err := n.updateRoutePeers(route); err != nil {
		return false, err
	}
	in := connect.NewRequest(&cluster.InstallTopicRequest{Target: route.Target, Change: q, Revision: serial, Phase: phase})
	for _, replica := range n.txnReplicas(route) {
		peer, ok := n.txnPeer(replica)
		if !ok {
			continue
		}
		var out *connect.Response[cluster.InstallTopicResponse]
		var err error
		if peer == nil {
			out, err = n.InstallTopic(n.storeCaller(ctx), in)
		} else {
			out, err = clusterv1connect.NewTopicAdminServiceClient(peer.client, peer.origin).InstallTopic(ctx, in)
		}
		if err == nil {
			return out.Msg.Ready, nil
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
	}
	return false, rpcError(connect.CodeUnavailable, "retry Topic change at current shard owners")
}

func (n *Node) InstallTopic(ctx context.Context, req *connect.Request[cluster.InstallTopicRequest]) (*connect.Response[cluster.InstallTopicResponse], error) {
	caller, err := permit(ctx, identity.StoreRole)
	if err != nil {
		return nil, err
	}
	sender, ok := caller.StoreID()
	if !ok || n.cfg.SeedStores[sender] == "" {
		return nil, messageFailure(messaging.ErrDenied)
	}
	r, err := n.routeTarget(req.Msg.Target)
	if err != nil {
		return nil, err
	}
	term, err := r.raft.QuorumLeaderTerm(ctx)
	if err != nil {
		return nil, proposalError(err)
	}
	raw, err := mvcc.TopicCommand(req.Msg)
	if err != nil {
		return nil, stateError(err, r)
	}
	outcome, err := r.raft.ProposeIfTerm(ctx, term, raw)
	if err != nil {
		return nil, proposalError(err)
	}
	if err = mvcc.CheckOutcome(outcome); err != nil {
		if req.Msg.Phase == "drain" && errors.Is(err, mvcc.ErrPending) || req.Msg.Phase == "seal" && (errors.Is(err, mvcc.ErrInvalid) || errors.Is(err, mvcc.ErrTooLarge)) {
			return connect.NewResponse(new(cluster.InstallTopicResponse)), nil
		}
		return nil, stateError(err, r)
	}
	return connect.NewResponse(&cluster.InstallTopicResponse{Ready: true}), nil
}
