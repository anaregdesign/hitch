package sdk

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
	"google.golang.org/protobuf/proto"
)

// MessagingAdmin administers Group positions with an operator identity.
// It is safe for concurrent use.
type MessagingAdmin struct {
	messages messageClient
}

// NewMessagingAdmin requires an operator certificate. Transaction options in
// cfg are ignored. Call Close when done.
func NewMessagingAdmin(cfg Config) (*MessagingAdmin, error) {
	router, _, timeout, err := newStoreRouter(cfg, "operator")
	if err != nil {
		return nil, err
	}
	if cfg.Observe != nil {
		configureObservers(router, nil, cfg.Observe)
	}
	return &MessagingAdmin{messages: messageClient{router, timeout}}, nil
}

// Close releases the admin client's connections.
func (a *MessagingAdmin) Close() {
	if a != nil && a.messages.router != nil {
		a.messages.router.Close()
	}
}

// Inspect reads an authorized live Group. Consumer and Generation are ignored.
// Supply ClusterIncarnation to reject observations after a restore.
func (s *Keyspace) Inspect(ctx context.Context, sub Subscription) (*cluster.InspectResponse, error) {
	return s.messages().inspect(ctx, s.topic(sub), sub.Group, sub.ClusterIncarnation)
}

// Inspect reads the current Group state, including the revision of a deleted
// Group. Use the observed incarnation and revision for subsequent changes.
func (a *MessagingAdmin) Inspect(ctx context.Context, topic *cluster.TopicPartition, group string) (*cluster.InspectResponse, error) {
	if a == nil {
		return nil, invalidRequest("a configured messaging administrator is required")
	}
	return a.messages.inspect(ctx, topic, group, nil)
}

func (m messageClient) inspect(ctx context.Context, topic *cluster.TopicPartition, group string, incarnation []byte) (*cluster.InspectResponse, error) {
	var out *cluster.InspectResponse
	err := m.call(ctx, topic, group, incarnation, func(ctx context.Context, c clusterv1connect.MessagingServiceClient, target *cluster.ShardTarget) error {
		res, err := c.Inspect(ctx, connect.NewRequest(&cluster.InspectRequest{Target: target, Topic: topic, Group: group}))
		if err != nil {
			return err
		}
		if !bytes.Equal(res.Msg.Incarnation, target.ClusterIncarnation) {
			return connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged)
		}
		out = res.Msg
		return nil
	})
	return out, err
}

func validReason(reason string) bool {
	return len(reason) <= 128 && strings.TrimSpace(reason) != "" && utf8.ValidString(reason)
}

// Control applies a conditional change to one partition. Leave Target unset.
// The SDK refreshes routing without changing the expected incarnation, revision
// or cursor. After an uncertain outcome retry the exact request or Inspect.
func (a *MessagingAdmin) Control(ctx context.Context, req *cluster.ControlRequest) (*cluster.ControlResponse, error) {
	if a == nil || req == nil || req.Target != nil || len(req.ExpectedIncarnation) == 0 || !validReason(req.Reason) {
		return nil, invalidRequest("Control requires an observed incarnation, a reason and no routing target")
	}
	in := proto.CloneOf(req)
	var out *cluster.ControlResponse
	err := a.messages.call(ctx, in.Topic, in.Group, in.ExpectedIncarnation, func(ctx context.Context, c clusterv1connect.MessagingServiceClient, target *cluster.ShardTarget) error {
		in.Target = target
		res, err := c.Control(ctx, connect.NewRequest(in))
		if err == nil {
			out = res.Msg
		}
		return err
	})
	return out, err
}

// Worker names one process under an authorized coordinator principal.
type Worker struct {
	Principal string
	Consumer  string
}

// RebalancePlan is a membership snapshot from the deployment's discovery
// service. Revision must increase on each new roster. ExpectedRevisions is
// the observed Group revision for every partition in order starting at zero.
// Keep both revisions and the full roster unchanged across retries.
type RebalancePlan struct {
	Keyspace           string
	TopicID            string
	Group              string
	Reason             string
	ClusterIncarnation []byte
	Revision           uint64
	ExpectedRevisions  []uint64
	Workers            []Worker
}

// Rebalance assigns each partition by rendezvous hashing over up to 256
// distinct workers. An empty roster parks every partition. Each assignment
// is independent. On error the result contains the confirmed prefix only.
// Retry the same plan after transient failure, or reconcile using Inspect.
func (a *MessagingAdmin) Rebalance(ctx context.Context, plan RebalancePlan) ([]*cluster.ControlResponse, error) {
	if a == nil || len(plan.ClusterIncarnation) == 0 || plan.Revision == 0 || !validReason(plan.Reason) ||
		len(plan.ExpectedRevisions) == 0 || len(plan.ExpectedRevisions) > 256 || len(plan.Workers) > 256 {
		return nil, invalidRequest("invalid Group rebalance plan")
	}
	seen := make(map[Worker]bool, len(plan.Workers))
	for _, w := range plan.Workers {
		if !instanceID(w.Principal) || !ValidKeyspace(w.Consumer) || seen[w] {
			return nil, invalidRequest("invalid or duplicate Group worker")
		}
		seen[w] = true
	}
	topic := &cluster.TopicPartition{Keyspace: plan.Keyspace, TopicId: plan.TopicID}
	// Check the vector length before changing any partition. Never replace a
	// caller-supplied CAS value with the revision observed by this read.
	state, err := a.messages.inspect(ctx, topic, plan.Group, plan.ClusterIncarnation)
	if err != nil {
		return nil, err
	}
	if int(state.Partitions) != len(plan.ExpectedRevisions) {
		return nil, invalidRequest("expected one Group revision per partition")
	}
	results := make([]*cluster.ControlResponse, 0, len(plan.ExpectedRevisions))
	for partition, expected := range plan.ExpectedRevisions {
		topic.Partition = uint32(partition)
		w := plan.winner(topic.Partition)
		result, err := a.Control(ctx, &cluster.ControlRequest{
			Topic: topic, Group: plan.Group, Reason: plan.Reason,
			ExpectedIncarnation: plan.ClusterIncarnation, ExpectedRevision: expected,
			Action:     cluster.ControlAction_CONTROL_ACTION_ASSIGN,
			Assignment: &cluster.Assignment{Revision: plan.Revision, Principal: w.Principal, Consumer: w.Consumer},
		})
		if err != nil {
			return results, err
		}
		results = append(results, result)
	}
	return results, nil
}

func (p RebalancePlan) winner(partition uint32) Worker {
	prefix := binary.BigEndian.AppendUint32([]byte(p.Keyspace+"\x00"+p.TopicID+"\x00"+p.Group+"\x00"), partition)
	var best Worker
	var maxScore [sha256.Size]byte
	for i, w := range p.Workers {
		key := append(prefix, w.Principal...)
		key = append(key, 0)
		score := sha256.Sum256(append(key, w.Consumer...))
		order := bytes.Compare(score[:], maxScore[:])
		if i == 0 || order > 0 || (order == 0 && cmp.Or(strings.Compare(w.Principal, best.Principal), strings.Compare(w.Consumer, best.Consumer)) < 0) {
			best, maxScore = w, score
		}
	}
	return best
}
