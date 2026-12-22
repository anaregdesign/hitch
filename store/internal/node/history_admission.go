package node

import (
	"context"

	"github.com/anaregdesign/hitch/store/internal/messaging"
)

// Bound expensive partition materializations independently of transport
// fan-out. Ordinary topics and source queues never wait for this budget.
var expandedHistories = make(chan struct{}, 2)

func reserveHistory(ctx context.Context, t *messaging.Topic) (func(), error) {
	if t.RetentionBytes <= messaging.MaxQueueBytes {
		return func() {}, nil
	}
	select {
	case expandedHistories <- struct{}{}:
		return func() { <-expandedHistories }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
