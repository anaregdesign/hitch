package mvcc

import (
	"errors"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

// Recompute the exact Group transition from the CAS preimage. Only a
// fresh completion may carry effects. A retry answered from LastAck must
// never be turned into a second KV write, even if retention changed.
func (m *Machine) applyAckEffects(batch txnWrites, next *state, view mvccReader, c *cluster.MessageCommand, groups []*cluster.GroupPosition) error {
	s, in := c.GetTopic(), c.EffectAck
	effects := in.Effects
	if !proto.Equal(in.Target, c.Target) || !proto.Equal(in.Topic, s.Topic) ||
		len(s.Groups) != 1 || len(s.History) != 0 || len(in.AdditionalTokens) != 0 ||
		effects == nil || effects.Keyspace != c.Keyspace || len(effects.Mutations) == 0 ||
		len(effects.OperationId) != 0 || len(effects.Publications) != 0 {
		return ErrInvalid
	}
	if err := validateApplyBody(effects, effects.Mutations[0].GetKey()); err != nil {
		return err
	}
	previous := messaging.FindGroup(&cluster.TopicPartitionState{Groups: groups}, in.Group)
	if previous == nil {
		return ErrInvalid
	}
	expected := proto.CloneOf(previous)
	check := &cluster.TopicPartitionState{Topic: s.Topic, Next: s.Next, NowMillis: s.NowMillis, Groups: []*cluster.GroupPosition{expected}}
	topic := m.policy.Topic(c.Keyspace, s.Topic.TopicId)
	if _, err := topic.Access(check, in.Group, c.EffectPrincipal, in.Consumer); err != nil {
		return ErrInvalid
	}
	if _, err := messaging.AckGroup(check, in, c.EffectPrincipal); err != nil ||
		expected.Next <= previous.Next || !proto.Equal(expected, s.Groups[0]) {
		return ErrInvalid
	}

	keys, err := m.onePhaseKeys(effects)
	if errors.Is(err, ErrWrongShard) {
		// The anchor was already routed. A redirect cannot co-locate
		// application keys that currently span shards.
		return ErrAckPlacement
	}
	if err != nil {
		return err
	}
	failed, err := checkOnePhase(next, view, c.Target, effects, keys, c.CommitTs)
	if errors.Is(err, ErrStaleOnePhaseCommitTs) {
		return ErrTxnConflict
	}
	if err != nil {
		return err
	}
	if failed != nil {
		return ErrAckCondition
	}

	// Only used to derive CDC identities. The 32-byte ACK digest cannot
	// alias a public 16-byte attempt or a timestamped 2PC participant.
	// The Group owns the receipt. Never create a second public primary.
	source := &cluster.TxnRef{
		Keyspace: c.Keyspace, PrimaryKey: c.Key, ClusterIncarnation: c.Target.ClusterIncarnation,
		CoordinatorId: c.EffectPrincipal, AttemptId: expected.LastAck,
	}
	_, err = m.writeOnePhase(batch, next, view, source, effects, keys, c.CommitTs, uint64(s.NowMillis))
	return err
}
