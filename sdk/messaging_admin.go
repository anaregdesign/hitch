package sdk

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"
	messaging "github.com/anaregdesign/hitch/pb/hitch/messaging/v1"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
)

type groupReader interface {
	inspect(context.Context, *messaging.InspectRequest) (*ClusterInspectResponse, error)
}

type messagingAdminBackend interface {
	groupReader
	control(context.Context, *ClusterControlRequest) (*ClusterControlResponse, error)
	Close()
}

// MessagingAdmin administers Group positions with an operator identity.
// It is safe for concurrent use.
type MessagingAdmin struct {
	backend messagingAdminBackend
	timeout time.Duration
}

// NewDirectMessagingAdmin requires an operator certificate. Transaction
// options in cfg are ignored. Call Close when done.
func NewDirectMessagingAdmin(cfg DirectConfig) (*MessagingAdmin, error) {
	b, timeout, err := newDirectBackend(cfg, "operator")
	if err != nil {
		return nil, err
	}
	if cfg.Observe != nil {
		configureObservers(b.router, nil, cfg.Observe)
	}
	return &MessagingAdmin{backend: b, timeout: timeout}, nil
}

// NewGatewayMessagingAdmin requires an operator certificate and a matching
// operator grant for each administered Keyspace. Call Close when done.
func NewGatewayMessagingAdmin(cfg GatewayConfig) (*MessagingAdmin, error) {
	backend, err := newGatewayBackend(cfg, "operator")
	if err != nil {
		return nil, err
	}
	return &MessagingAdmin{backend: operatorGateway{backend}, timeout: backend.timeout}, nil
}

// Close releases the admin client's connections.
func (a *MessagingAdmin) Close() {
	if a != nil && a.backend != nil {
		a.backend.Close()
	}
}

// Inspect reads an authorized live Group. Consumer and Generation are ignored.
// Supply ClusterIncarnation to reject observations after a restore.
func (s *Keyspace) Inspect(ctx context.Context, sub Subscription) (*ClusterInspectResponse, error) {
	if s == nil || s.client == nil {
		return nil, invalidRequest("a configured Keyspace is required")
	}
	return inspectGroup(ctx, s.client.backend, s.client.operationTimeout, s.topic(sub), sub.Group, sub.ClusterIncarnation, sub.RoutingRevision)
}

// Inspect reads the current Group state, including the revision of a deleted
// Group. Use the observed incarnation and revision for subsequent changes.
func (a *MessagingAdmin) Inspect(ctx context.Context, topic *ClusterTopicPartition, group string) (*ClusterInspectResponse, error) {
	if a == nil || a.backend == nil {
		return nil, invalidRequest("a configured messaging administrator is required")
	}
	return inspectGroup(ctx, a.backend, a.timeout, topic, group, nil)
}

func validGroup(topic *ClusterTopicPartition, group string) bool {
	return ValidKeyspace(topic.GetKeyspace()) && ValidKeyspace(topic.GetTopicId()) && ValidKeyspace(group)
}

func inspectGroup(ctx context.Context, backend groupReader, timeout time.Duration, topic *ClusterTopicPartition, group string, incarnation []byte, revisions ...uint64) (*ClusterInspectResponse, error) {
	if !validGroup(topic, group) || len(incarnation) > 64 {
		return nil, invalidRequest("invalid Topic partition or Group")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var revision uint64
	if len(revisions) > 0 {
		revision = revisions[0]
	}
	out, err := backend.inspect(ctx, &messaging.InspectRequest{Topic: topic, Group: group, Incarnation: incarnation, RoutingRevision: revision})
	if err != nil {
		return nil, normalizeError(err)
	}
	if revision != 0 && revision != out.RoutingRevision {
		return nil, publicError(connect.NewError(connect.CodeAborted, errors.New("Topic routing revision changed")))
	}
	if len(out.Incarnation) == 0 || len(out.Incarnation) > 64 || (len(incarnation) > 0 && !bytes.Equal(incarnation, out.Incarnation)) {
		return nil, publicError(connect.NewError(connect.CodeAborted, routing.ErrClusterIncarnationChanged))
	}
	return out, nil
}

func validReason(reason string) bool {
	return len(reason) <= 128 && strings.TrimSpace(reason) != "" && utf8.ValidString(reason)
}

// Control applies a conditional change to one partition. The SDK refreshes
// routing without changing the expected incarnation, revision or cursor.
// After an uncertain outcome retry the exact request or Inspect.
func (a *MessagingAdmin) Control(ctx context.Context, req *ClusterControlRequest) (*ClusterControlResponse, error) {
	if a == nil || a.backend == nil || req == nil || !validGroup(req.Topic, req.Group) ||
		len(req.ExpectedIncarnation) == 0 || len(req.ExpectedIncarnation) > 64 || !validReason(req.Reason) {
		return nil, invalidRequest("Control requires a Group, an observed incarnation and a reason")
	}
	ctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	out, err := a.backend.control(ctx, req)
	return out, normalizeError(err)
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
	RoutingRevision    uint64
	Keyspace           string
	TopicID            string
	Group              string
	Reason             string
	ClusterIncarnation []byte
	Revision           uint64
	ExpectedRevisions  []uint64
	Workers            []Worker
}

// Rebalance assigns each partition by rendezvous hashing over a versioned roster of
// distinct workers. An empty roster parks every partition. Each assignment
// is independent. On error the result contains the confirmed prefix only.
// Retry the same plan after transient failure, or reconcile using Inspect.
func (a *MessagingAdmin) Rebalance(ctx context.Context, plan RebalancePlan) ([]*ClusterControlResponse, error) {
	if a == nil || a.backend == nil || len(plan.ClusterIncarnation) == 0 || plan.Revision == 0 || !validReason(plan.Reason) ||
		len(plan.ExpectedRevisions) == 0 || len(plan.ExpectedRevisions) > (1<<20)/8 || len(plan.Workers) > (1<<20)/16 {
		return nil, invalidRequest("invalid Group rebalance plan")
	}
	remaining := 1 << 20
	seen := make(map[Worker]bool, len(plan.Workers))
	for _, w := range plan.Workers {
		remaining -= len(w.Principal) + len(w.Consumer) + 16
		if remaining < 0 || !instanceID(w.Principal) || !ValidKeyspace(w.Consumer) || seen[w] {
			return nil, invalidRequest("invalid or duplicate Group worker")
		}
		seen[w] = true
	}
	topic := &ClusterTopicPartition{Keyspace: plan.Keyspace, TopicId: plan.TopicID}
	// Check the vector length before changing any partition. Never replace a
	// caller-supplied CAS value with the revision observed by this read.
	state, err := inspectGroup(ctx, a.backend, a.timeout, topic, plan.Group, plan.ClusterIncarnation, plan.RoutingRevision)
	if err != nil {
		return nil, err
	}
	if int(state.Partitions) != len(plan.ExpectedRevisions) {
		return nil, invalidRequest("expected one Group revision per partition")
	}
	results := make([]*ClusterControlResponse, 0, len(plan.ExpectedRevisions))
	for partition, expected := range plan.ExpectedRevisions {
		topic.Partition = uint32(partition)
		w := plan.winner(topic.Partition)
		result, err := a.Control(ctx, &ClusterControlRequest{
			Topic: topic, Group: plan.Group, Reason: plan.Reason,
			ExpectedIncarnation: plan.ClusterIncarnation, ExpectedRevision: expected, RoutingRevision: state.RoutingRevision,
			Action:     ClusterControlAction_CONTROL_ACTION_ASSIGN,
			Assignment: &ClusterAssignment{Revision: plan.Revision, Principal: w.Principal, Consumer: w.Consumer},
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
