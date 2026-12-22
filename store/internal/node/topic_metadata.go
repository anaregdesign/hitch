package node

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

const topicPage = 64 << 10

// GetTopic uses one catalog barrier per page. Later pages must pin the
// same incarnation and revision. No list operation discloses other Topics.
func (n *Node) GetTopic(ctx context.Context, req *connect.Request[cluster.GetTopicRequest]) (*connect.Response[cluster.GetTopicResponse], error) {
	q := req.Msg
	id, err := n.permitSpace(ctx, q.Keyspace, identity.OperatorRole, identity.CoordinatorRole)
	if err != nil {
		return nil, err
	}
	local := n.localReplica(catalogGroupID)
	if n.isShuttingDown() || local == nil {
		return nil, rpcError(connect.CodeUnavailable, "catalog leader required")
	}
	if _, err = local.raft.QuorumLeaderTerm(ctx); err != nil {
		return nil, proposalError(err)
	}
	reg := n.catalog.Topics()
	if reg.Frozen(q.Keyspace, q.TopicId) && reg.Decision == "activate" {
		return nil, rpcError(connect.CodeUnavailable, "Topic installation in progress")
	}
	t, rev, err := reg.Current(n.cfg.Messaging, q.Keyspace, q.TopicId)
	if err != nil {
		return nil, messageFailure(err)
	}
	if id.Role != identity.OperatorRole {
		if t == nil {
			return nil, messageFailure(messaging.ErrDenied)
		}
		allowed := slices.Contains(t.Publishers, id.ID)
		for _, grant := range t.Groups {
			allowed = allowed || slices.Contains(grant, id.ID)
		}
		if !allowed {
			return nil, messageFailure(messaging.ErrDenied)
		}
	}
	if rev == 0 {
		return nil, rpcError(connect.CodeNotFound, "Topic not found")
	}
	r := &cluster.GetTopicResponse{Incarnation: n.cfg.Incarnation, Revision: rev}
	if q.Offset != 0 && q.Revision == 0 || q.Revision != 0 && (q.Revision != r.Revision || !bytes.Equal(q.Incarnation, r.Incarnation)) {
		return nil, messageFailure(messaging.ErrFenced)
	}
	if t == nil {
		r.Deleted = true
		return connect.NewResponse(r), nil
	}
	b, err := json.Marshal(t)
	if err != nil || int(q.Offset) >= len(b) || q.Offset%topicPage != 0 {
		return nil, messageFailure(messaging.ErrInvalid)
	}
	r.Digest = messaging.Digest(b)
	end := min(int(q.Offset)+topicPage, len(b))
	r.Definition = b[q.Offset:end]
	if end < len(b) {
		r.NextOffset = uint32(end)
	}
	return connect.NewResponse(r), nil
}
