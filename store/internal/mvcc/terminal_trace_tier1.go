//go:build tier1

package mvcc

import (
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/terminalpb"
)

// TrialAppliedCommand counts physical proposals on the serving replica, not
// speculative attempts or the number of keys represented by each command.
func TrialAppliedCommand(raw []byte) (kind string, count int, err error) {
	if len(raw) == 0 {
		return "", 0, nil
	}
	if len(raw) < 2 || raw[0] != commandVersion {
		return "", 0, errCorrupt
	}
	switch raw[1] {
	case fenceGet:
		return "fence_get", 1, nil
	case fenceBatch:
		return "fence_batch_get", 1, nil
	case fenceScan:
		return "fence_scan", 1, nil
	case fencePrimary:
		return "fence_primary_status", 1, nil
	case onePhase:
		return "one_phase", 1, nil
	case prewrite:
		req := new(cluster.PrewriteRequest)
		if err := unmarshalCommand(raw[2:], req); err != nil {
			return "", 0, err
		}
		if req.Primary != nil {
			return "prewrite_primary", 1, nil
		}
		return "prewrite_secondary", 1, nil
	case finish:
		return "finish_primary", 1, nil
	case resolve:
		return "resolve", 1, nil
	case recoveryComplete:
		return "recovery_complete", 1, nil
	case batchResolve:
		req := new(terminalpb.ApplyTerminalResolutions)
		err := unmarshalCommand(raw[2:], req)
		return "batch_resolve", len(req.Items), err
	case batchRecoveryComplete:
		req := new(terminalpb.PrimaryTransactions)
		err := unmarshalCommand(raw[2:], req)
		return "batch_recovery_complete", len(req.Transactions), err
	default:
		return "", 0, nil
	}
}

func TrialPrimaryDecision(raw, result []byte) (start, commit uint64, err error) {
	resp, err := DecodeFinishPrimary(result)
	if err != nil || resp.GetStatus().GetCommitted() == nil {
		return 0, 0, err
	}
	if len(raw) < 3 {
		return 0, 0, errCorrupt
	}
	req := new(cluster.FinishPrimaryRequest)
	if err := unmarshalCommand(raw[3:], req); err != nil {
		return 0, 0, err
	}
	return req.GetTransaction().GetStartTs(), resp.GetStatus().GetCommitted().GetCommitTs(), nil
}
