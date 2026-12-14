//go:build tier1

package mvcc

import (
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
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
	case prewrite, combinedPrewrite:
		if len(raw) < 10 {
			return "", 0, errCorrupt
		}
		req := new(cluster.PrewriteRequest)
		if err := decodePrewriteCommand(raw[1], raw[10:], req); err != nil {
			return "", 0, err
		}
		if req.GetPrimary().GetCombined() != nil {
			return "combined_primary", 1, nil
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
		req := new(cluster.ResolveLocksRequest)
		err := unmarshalCommand(raw[2:], req)
		return "batch_resolve", len(req.Entries), err
	case batchRecoveryComplete:
		req := new(cluster.GetTerminalPrimaryStatusRequest)
		err := unmarshalCommand(raw[2:], req)
		return "batch_recovery_complete", len(req.Transactions), err
	default:
		return "", 0, nil
	}
}

func TrialPrimaryDecision(raw, result []byte) (start, commit uint64, err error) {
	if len(raw) >= 10 && raw[1] == combinedPrewrite {
		req := new(cluster.PrewriteRequest)
		if err := decodePrewriteCommand(raw[1], raw[10:], req); err != nil {
			return 0, 0, err
		}
		resp, err := DecodePrewrite(result)
		if err != nil || resp.GetDecision().GetCommitted() == nil {
			return 0, 0, err
		}
		return req.Transaction.GetStartTs(), resp.GetDecision().GetCommitted().GetCommitTs(), nil
	}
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
