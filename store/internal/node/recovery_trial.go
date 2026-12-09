package node

import (
	"context"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/consensus"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

type LeaderBalanceOptions struct {
	Tick     time.Duration
	Hold     time.Duration
	Cooldown time.Duration
}

type appliedTrialConfig struct {
	observeTimestamp    func(timestampTrialEvent)
	observeRecovery     func(recoveryTrialEvent)
	observeTerminalRead func(terminalReadTrialEvent)
	observeApplied      func(group, index uint64, command, result []byte)
	maintenance         *MaintenanceOptions
	leaderBalance       *LeaderBalanceOptions
}

func (t *appliedTrialConfig) apply(group uint64, apply func(uint64, []byte) ([]byte, error)) func(uint64, []byte) ([]byte, error) {
	if t == nil || t.observeApplied == nil {
		return apply
	}
	return func(index uint64, command []byte) ([]byte, error) {
		result, err := apply(index, command)
		if err == nil {
			t.observeApplied(group, index, command, result)
		}
		return result, err
	}
}

func (t *appliedTrialConfig) applyBatch(group uint64, applyBatch func([]consensus.CommittedEntry) ([][]byte, error)) func([]consensus.CommittedEntry) ([][]byte, error) {
	if t == nil || t.observeApplied == nil {
		return applyBatch
	}
	return func(entries []consensus.CommittedEntry) ([][]byte, error) {
		results, err := applyBatch(entries)
		if err == nil {
			for i, entry := range entries {
				var result []byte
				if i < len(results) {
					result = results[i]
				}
				t.observeApplied(group, entry.Index, entry.Command, result)
			}
		}
		return results, err
	}
}

type recoveryTrialEvent struct {
	Operation, Source string
	Txn               *cluster.TxnRef
	Start, End        time.Time
	Count             int
	Err               error
}

func recoverySourceLabel(source recoverySource) string {
	if source == recoveryDecision {
		return "decision"
	}
	return "scan"
}

func (n *Node) traceRecovery(operation, source string, txn *cluster.TxnRef, start time.Time, count int, err error) {
	if trial := n.privateAppliedTrial; trial != nil && trial.observeRecovery != nil {
		trial.observeRecovery(recoveryTrialEvent{operation, source, txn, start, time.Now(), count, err})
	}
}

func (n *Node) withReadPrimaryResolver(ctx context.Context, operation string, request proto.Message) context.Context {
	terminal := n.cfg.ResolveTerminalIntentsOnRead && !mvcc.HasReadViewToken(request)
	if !terminal && (n.privateAppliedTrial == nil || n.privateAppliedTrial.observeRecovery == nil) {
		return mvcc.WithPrimaryResolver(ctx, n.lookupPrimary)
	}
	return mvcc.WithPrimaryResolver(ctx, func(ctx context.Context, txn *cluster.TxnRef) (*cluster.PrimaryStatus, error) {
		if terminal {
			// Query again after the fence; a prior nonterminal probe
			// cannot interpret the newly pinned snapshot.
			status, err := n.lookupTerminalPrimary(ctx, txn, 0, "fenced/"+operation)
			if err == nil && status != nil {
				return status, nil
			}
		}
		return n.observePrimaryLookup(ctx, txn, "read_primary_status/"+operation)
	})
}

func (n *Node) observePrimaryLookup(ctx context.Context, txn *cluster.TxnRef, operation string) (*cluster.PrimaryStatus, error) {
	if n.privateAppliedTrial == nil || n.privateAppliedTrial.observeRecovery == nil {
		return n.lookupPrimary(ctx, txn)
	}
	start := time.Now()
	status, err := n.lookupPrimary(ctx, txn)
	n.traceRecovery(operation, "", txn, start, 1, err)
	return status, err
}

type terminalReadTrialEvent struct {
	Operation, Stage, Source string
	Group                    uint64
	Txn                      *cluster.TxnRef
	Start, End               time.Time
	Count                    int
	Err                      error
}

func (n *Node) terminalTrialStart() time.Time {
	if t := n.privateAppliedTrial; t != nil && t.observeTerminalRead != nil {
		return time.Now()
	}
	return time.Time{}
}

func (n *Node) traceTerminalRead(start time.Time, operation, stage, source string, group uint64, txn *cluster.TxnRef, count int, err error) {
	if !start.IsZero() {
		n.privateAppliedTrial.observeTerminalRead(terminalReadTrialEvent{
			Operation: operation, Stage: stage, Source: source, Group: group, Txn: txn,
			Start: start, End: time.Now(), Count: count, Err: err,
		})
	}
}
