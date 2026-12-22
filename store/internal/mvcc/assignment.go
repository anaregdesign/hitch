package mvcc

import (
	"context"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
)

// AssignmentPosition looks up only the compact Group metadata. A roster
// read does not need the retained payload, token window or producer lanes.
func (m *Machine) AssignmentPosition(ctx context.Context, target *cluster.ShardTarget, ks string, key []byte, group string) (*cluster.GroupPosition, error) {
	v, err := m.messageView(target, ks, key)
	if err != nil {
		return nil, err
	}
	defer v.base.Close()
	raw, err := lookup(ctx, v, addressKey(topicFamily, ks, key))
	if err != nil {
		return nil, err
	}
	h, err := parseHead(raw, true)
	if err != nil {
		return nil, err
	}
	groups, err := h.positions(ctx, v, ks, key)
	if err != nil {
		return nil, err
	}
	return messaging.FindGroup(&cluster.TopicPartitionState{Groups: groups}, group), nil
}
