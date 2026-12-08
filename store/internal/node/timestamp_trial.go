package node

import "time"

type timestampTrialEvent struct {
	Operation                 string
	Start, End                time.Time
	Count, Term, First, Upper uint64
	Err                       error
}

func (n *Node) timestampTrialStart() time.Time {
	if trial := n.privateAppliedTrial; trial != nil && trial.observeTimestamp != nil {
		return time.Now()
	}
	return time.Time{}
}

func (n *Node) traceTimestamp(operation string, start time.Time, count, term, first, upper uint64, err error) {
	if trial := n.privateAppliedTrial; trial != nil && trial.observeTimestamp != nil {
		trial.observeTimestamp(timestampTrialEvent{operation, start, time.Now(), count, term, first, upper, err})
	}
}
