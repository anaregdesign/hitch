package node

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sync"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"google.golang.org/protobuf/proto"
)

const (
	automaticPolicyPath     = "/operator/topology/automatic-split/policy"
	automaticStatusPath     = "/operator/topology/automatic-split/status"
	automaticTickPath       = "/internal/topology/automatic-split/reconcile"
	automaticAssessmentPath = "/internal/topology/automatic-split/assessment"
	automaticFencePath      = "/internal/topology/automatic-split/fence"
	automaticTickInterval   = 3 * time.Second
	automaticTickBudget     = 9 * time.Second
	moveStagingBytes        = 2 * mvcc.MaxSplitSeedBytes
)

type automaticPolicyUpdate struct {
	Revision     uint64                   `json:"expected_revision"`
	Enabled      *bool                    `json:"enabled"`
	Limits       *catalog.AutomaticLimits `json:"limits,omitempty"`
	Policy       *splitPolicy             `json:"policy,omitempty"`
	Evidence     []automaticEvidence      `json:"evidence,omitempty"`
	Destinations []uint64                 `json:"destination_stores,omitempty"`
}

type automaticEvidence struct {
	Target   *cluster.ShardTarget `json:"target"`
	Evidence splitEvidence        `json:"evidence"`
}

func (n *Node) serveAutomaticPolicy(w http.ResponseWriter, r *http.Request) {
	if !allowAutomatic(w, r, identity.OperatorRole) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), splitAssessmentTimeout)
	defer cancel()
	if err := n.catalogBarrier(ctx); err != nil {
		writeAutomaticError(w, err)
		return
	}
	if r.Method == http.MethodGet {
		writeInspection(w, struct {
			Incarnation []byte                   `json:"incarnation"`
			Policy      *catalog.AutomaticPolicy `json:"configuration"`
		}{n.cfg.Incarnation, n.catalog.AutomaticPolicy()})
		return
	}
	var update automaticPolicyUpdate
	if !readSplitInspection(w, r, &update) {
		return
	}
	policy, err := update.configuration()
	if err != nil {
		writeAutomaticError(w, err)
		return
	}
	if policy != nil && policy.Enabled && (!n.cfg.ExecuteSplits || n.splitMaintenanceActive()) {
		writeAutomaticError(w, catalog.ErrAutomaticDisabled)
		return
	}
	result, err := n.proposeAutomatic(ctx, 0, catalog.AutomaticCommandInput{
		Action: catalog.ConfigureAutomatic, Revision: update.Revision, Policy: policy,
	})
	if err != nil {
		writeAutomaticError(w, err)
		return
	}
	writeInspection(w, result)
}

func (u automaticPolicyUpdate) configuration() (*catalog.AutomaticPolicy, error) {
	if u.Enabled == nil {
		return nil, catalog.ErrInvalid
	}
	if !*u.Enabled && u.Policy == nil && u.Limits == nil && len(u.Evidence) == 0 && len(u.Destinations) == 0 {
		return nil, nil // Replicated off switch; keep measurements for admitted work.
	}
	if u.Policy == nil || !u.Policy.valid() || u.Limits == nil ||
		len(u.Evidence) > catalog.MaxAutomaticInputs || len(u.Destinations) > catalog.MaxAutomaticInputs {
		return nil, catalog.ErrInvalid
	}
	model, err := json.Marshal(u.Policy)
	if err != nil {
		return nil, err
	}
	cfg := &catalog.AutomaticPolicy{Enabled: *u.Enabled, Limits: *u.Limits, Model: model, Destinations: u.Destinations}
	for _, entry := range u.Evidence {
		if !validSplitProbeTarget(entry.Target) || entry.Evidence.MeasuredAt.IsZero() ||
			entry.Evidence.CatalogSpare == nil || !finite(*entry.Evidence.CatalogSpare) || *entry.Evidence.CatalogSpare < 0 ||
			len(entry.Evidence.Stores) < 3 || len(entry.Evidence.Stores) > maxSplitStoreCount {
			return nil, catalog.ErrInvalid
		}
		for _, store := range entry.Evidence.Stores {
			if store.StoreID == 0 || store.SharedHeadroom == nil || !validSplitRate(store.LeaderRoom) {
				return nil, catalog.ErrInvalid
			}
		}
		raw, err := json.Marshal(entry.Evidence)
		if err != nil {
			return nil, err
		}
		cfg.Evidence = append(cfg.Evidence, catalog.AutomaticEvidence{Target: entry.Target, Body: raw})
	}
	return cfg, nil
}

func (n *Node) serveAutomaticStatus(w http.ResponseWriter, r *http.Request) {
	if !allowAutomatic(w, r, identity.OperatorRole) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), splitAssessmentTimeout)
	defer cancel()
	if err := n.catalogBarrier(ctx); err != nil {
		writeAutomaticError(w, err)
		return
	}
	if r.Method == http.MethodGet {
		var after [16]byte
		if cursor := r.URL.Query().Get("after"); cursor != "" {
			if decoded, err := hex.DecodeString(cursor); err != nil || len(decoded) != len(after) {
				writeAutomaticError(w, catalog.ErrInvalid)
				return
			} else {
				copy(after[:], decoded)
			}
		}
		const page = 16
		results := n.catalog.AutomaticStatuses(after, page+1)
		reply := struct {
			Operations []catalog.AutomaticStatus `json:"operations"`
			Next       string                    `json:"next,omitempty"`
		}{Operations: results}
		if len(results) > page {
			reply.Operations = results[:page]
			reply.Next = hex.EncodeToString(results[page-1].Decision.Id.RequestId)
		}
		writeInspection(w, reply)
		return
	}
	var id cluster.TopologyChangeId
	if !readSplitInspection(w, r, &id) {
		return
	}
	status, err := n.catalog.AutomaticStatus(&id)
	if err != nil {
		writeAutomaticError(w, err)
		return
	}
	writeInspection(w, status)
}

func allowAutomatic(w http.ResponseWriter, r *http.Request, role identity.Role) bool {
	if _, err := permit(r.Context(), role); err != nil {
		http.Error(w, "caller is not authorized for this automatic topology procedure", http.StatusForbidden)
		return false
	}
	w.Header().Set("Cache-Control", "no-store")
	return true
}

func writeAutomaticError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, catalog.ErrInvalid), errors.Is(err, catalog.ErrIncarnation):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case errors.Is(err, catalog.ErrNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.Is(err, catalog.ErrAlreadyExists), errors.Is(err, catalog.ErrStale), errors.Is(err, catalog.ErrBusy),
		errors.Is(err, catalog.ErrAutomaticDisabled), errors.Is(err, catalog.ErrAutomaticBudget), errors.Is(err, catalog.ErrAutomaticCooldown):
		http.Error(w, err.Error(), http.StatusConflict)
	case errors.Is(err, catalog.ErrUnauthorized), errors.Is(err, catalog.ErrStoreNotRegistered):
		http.Error(w, err.Error(), http.StatusForbidden)
	default:
		http.Error(w, "Catalog automatic topology authority is unavailable", http.StatusServiceUnavailable)
	}
}

type automaticTickRequest struct {
	Incarnation []byte `json:"incarnation"`
}

type automaticTickResult struct {
	Reason string `json:"reason"`
}

// The controller credential can only request a reconciliation tick. It
// cannot nominate a shard, supply evidence, or send a topology command.
func (n *Node) serveAutomaticTick(w http.ResponseWriter, r *http.Request) {
	if !allowAutomatic(w, r, identity.SplitControllerRole) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), automaticTickBudget)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()
	var input automaticTickRequest
	if !readSplitInspection(w, r, &input) {
		return
	}
	if !bytes.Equal(input.Incarnation, n.cfg.Incarnation) {
		writeAutomaticError(w, catalog.ErrIncarnation)
		return
	}
	if err := n.catalogBarrier(ctx); err != nil {
		writeAutomaticError(w, err)
		return
	}
	caller, _ := permit(ctx, identity.SplitControllerRole)
	id, ok := caller.SplitControllerStoreID()
	if !ok || n.catalog.Store(id) == nil {
		writeAutomaticError(w, catalog.ErrStoreNotRegistered)
		return
	}
	if !n.automaticBusy.CompareAndSwap(false, true) {
		writeAutomaticError(w, catalog.ErrBusy)
		return
	}
	defer n.automaticBusy.Store(false)
	if now := time.Now(); now.Before(n.automaticNext) {
		writeInspection(w, automaticTickResult{Reason: "throttled"})
		return
	} else {
		n.automaticNext = now.Add(automaticTickInterval)
	}
	local := n.localReplica(catalogGroupID)
	if local == nil {
		writeAutomaticError(w, errors.New("Catalog leader required"))
		return
	}
	status, err := local.raft.Status(ctx)
	if err != nil || status.Lead != local.replicaID || !local.raft.IsLeader() {
		writeAutomaticError(w, errors.New("Catalog leader required"))
		return
	}
	reason, err := n.automaticTick(ctx, status.GetTerm())
	if n.operations != nil {
		if err != nil {
			n.operations.recordAutomatic("error")
		} else {
			n.operations.recordAutomatic(reason)
		}
	}
	if err != nil {
		writeAutomaticError(w, err)
		return
	}
	writeInspection(w, automaticTickResult{Reason: reason})
}

func (n *Node) startAutomaticController(credentials *identity.Credentials) {
	type endpoint struct {
		origin string
		client *http.Client
	}
	var endpoints []endpoint
	for _, id := range sortedIDs(n.cfg.SeedStores) {
		endpoints = append(endpoints, endpoint{
			origin: n.cfg.SeedStores[id],
			client: &http.Client{Transport: credentials.ClientTransport(identity.Store(id)),
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		})
	}
	n.worker.Go(func() {
		for _, endpoint := range endpoints {
			defer endpoint.client.CloseIdleConnections()
		}
		ticker := time.NewTicker(automaticTickInterval)
		defer ticker.Stop()
		next, last := 0, ""
		for {
			select {
			case <-n.ctx.Done():
				return
			case <-ticker.C:
			}
			reason := "catalog_unavailable"
			for range endpoints {
				endpoint := endpoints[next]
				ctx, cancel := context.WithTimeout(n.ctx, automaticTickBudget+time.Second)
				var output automaticTickResult
				err := postControl(ctx, endpoint.client, endpoint.origin, automaticTickPath,
					automaticTickRequest{Incarnation: n.cfg.Incarnation}, &output)
				cancel()
				if err == nil {
					reason = output.Reason
					break
				}
				next = (next + 1) % len(endpoints)
				if n.ctx.Err() != nil {
					return
				}
			}
			if last != reason {
				log.Printf("Store %d automatic topology: %s", n.cfg.StoreID, reason)
				last = reason
			}
		}
	})
}

func (n *Node) proposeAutomatic(ctx context.Context, term uint64, input catalog.AutomaticCommandInput) (catalog.AutomaticCommandResult, error) {
	local := n.localReplica(catalogGroupID)
	if local == nil || !local.raft.IsLeader() || ctx.Err() != nil {
		return catalog.AutomaticCommandResult{}, errors.New("Catalog leader required")
	}
	input.Now = time.Now().Unix()
	command, err := catalog.AutomaticCommand(input)
	if err != nil {
		return catalog.AutomaticCommandResult{}, err
	}
	var applied []byte
	if term == 0 {
		applied, err = local.raft.Propose(ctx, command)
	} else {
		applied, err = local.raft.ProposeIfTerm(ctx, term, command)
	}
	if err != nil {
		return catalog.AutomaticCommandResult{}, err
	}
	return catalog.DecodeAutomatic(applied)
}

func (n *Node) automaticTick(ctx context.Context, term uint64) (string, error) {
	policy := n.catalog.AutomaticPolicy()
	if policy == nil {
		return "off", nil
	}
	enabled := n.cfg.ExecuteSplits && policy.Enabled && !n.splitMaintenanceActive()
	work := n.catalog.AutomaticWork()
	if len(work) != 0 {
		entry := work[n.automaticPlacementCursor%len(work)]
		n.automaticPlacementCursor = (n.automaticPlacementCursor + 1) % len(work)
		if entry.Settle {
			_, err := n.proposeAutomatic(ctx, term, catalog.AutomaticCommandInput{Action: catalog.SettleAutomaticSplit, ID: entry.ID})
			if err != nil {
				return "", err
			}
		}
		if entry.Placement != nil {
			moveCtx, cancel := context.WithTimeout(ctx, splitAssessmentTimeout+2*time.Second)
			err := n.reconcileAutomaticPlacement(moveCtx, term, policy, enabled, entry)
			cancel()
			if err != nil && !errors.Is(err, catalog.ErrStale) {
				if ctx.Err() != nil {
					return "", err
				}
				log.Printf("Catalog automatic placement %x: %v", entry.ID, err)
			}
		}
	}
	if !enabled {
		return "off_or_maintenance", nil
	}
	if reason, acted, err := n.planAutomaticMergeTick(ctx, term, policy); acted || err != nil {
		return reason, err
	}
	if len(policy.Evidence) == 0 {
		return "missing_evidence", nil
	}
	entry := policy.Evidence[n.automaticSplitCursor%len(policy.Evidence)]
	n.automaticSplitCursor = (n.automaticSplitCursor + 1) % len(policy.Evidence)
	return n.planAutomaticSplit(ctx, term, policy, entry)
}

func automaticInput(model, body json.RawMessage, target *cluster.ShardTarget) (splitAssessmentInput, error) {
	input := splitAssessmentInput{Target: target}
	// A hysteresis-only policy may evaluate merges but cannot supply the
	// traffic model needed to choose and recheck a split boundary.
	if !validSplitProbeTarget(target) || json.Unmarshal(model, &input.Policy) != nil ||
		!input.Policy.valid() || input.Policy.Trigger == 0 {
		return input, errors.New("missing or invalid measured automatic split policy")
	}
	if json.Unmarshal(body, &input.Evidence) != nil || !input.Evidence.fresh(time.Now(), splitWindowDuration) {
		return input, errors.New("automatic split evidence is missing or stale")
	}
	return input, nil
}

func (n *Node) planAutomaticSplit(ctx context.Context, term uint64, policy *catalog.AutomaticPolicy, entry catalog.AutomaticEvidence) (string, error) {
	id := catalog.AutomaticSplitID(entry.Target, policy.Revision)
	change := &cluster.TopologyChangeId{RequestId: id[:], ClusterIncarnation: n.cfg.Incarnation}
	if _, err := n.catalog.AutomaticStatus(change); err == nil {
		return "recorded", nil
	} else if !errors.Is(err, catalog.ErrNotFound) {
		return "", err
	}
	input, err := automaticInput(policy.Model, entry.Body, entry.Target)
	if err != nil {
		return "missing_evidence", nil
	}
	if err := n.catalog.CheckAutomaticSplitPrecheck(input.Target, policy.Revision, time.Now().Unix()); err != nil {
		switch {
		case errors.Is(err, catalog.ErrAutomaticDisabled):
			return "off", nil
		case errors.Is(err, catalog.ErrAutomaticBudget):
			return "budget", nil
		case errors.Is(err, catalog.ErrAutomaticCooldown):
			return "cooldown_or_oversized_seed", nil
		case errors.Is(err, catalog.ErrBusy):
			return splitReasonNames[splitTopologyBusy], nil
		case errors.Is(err, catalog.ErrStale), errors.Is(err, catalog.ErrNotFound):
			return splitReasonNames[splitStaleTarget], nil
		default:
			return "", err
		}
	}
	if h := input.Policy.Hysteresis; h != nil {
		if !h.withDefaultMode(n.cfg.TrafficSplitMode).executeEnabled() {
			return "off", nil
		}
		if n.automaticAges.age(input.Target) < h.MinTransitionCooldownAge {
			return "cooldown_or_oversized_seed", nil
		}
	}
	probe := n.splitCatalogProbe(ctx, splitProbeInput{Target: input.Target, Catalog: true, MaxLag: input.Policy.MaxReplicaLag})
	if probe.Reason != splitRecommended {
		return splitReasonNames[probe.Reason], nil
	}
	result, err := n.assessAutomaticLeader(ctx, probe.Route, input)
	if err != nil {
		return "serving_leader_unavailable", nil
	}
	rec := result.Recommendation
	if rec == nil {
		if slices.Contains(splitReasonNames[1:], result.Reason) {
			return result.Reason, nil
		}
		return "unavailable", nil
	}
	if !proto.Equal(rec.Target, input.Target) || !mvcc.InteriorSplitBoundary(probe.Route.Range, rec.Boundary) {
		return "", catalog.ErrStale
	}
	if h := input.Policy.Hysteresis; h != nil {
		// EstimateRangeBytes stops strictly above its cutoff. The split
		// threshold is inclusive and the size policy requires at least 4 bytes.
		obs, ok := n.queryLeaderMergeTelemetry(ctx, probe.Route, h.SplitBytesThreshold-1)
		if !ok {
			return "serving_leader_unavailable", nil
		}
		obs.AgeSinceLastTransition = n.automaticAges.age(input.Target)
		if !h.withDefaultMode(n.cfg.TrafficSplitMode).MayAutoSplit(obs) {
			return "below_split_threshold", nil
		}
	}
	from, to := n.planAutomaticPlacement(ctx, policy, probe.Route, input.Policy.MaxReplicaLag)
	now := time.Now()
	if n.splitMaintenanceActive() {
		return "maintenance", nil
	}
	if !input.Evidence.fresh(now, splitWindowDuration) || now.Before(rec.SamplesThrough) ||
		!now.Before(rec.SamplesThrough.Add(splitWindowDuration)) {
		return "stale_evidence", nil
	}
	resultApply, err := n.proposeAutomatic(ctx, term, catalog.AutomaticCommandInput{
		Action: catalog.AdmitAutomaticSplit, Revision: policy.Revision, ID: id,
		Target: input.Target, Boundary: rec.Boundary, FromStore: from, ToStore: to,
	})
	if err != nil {
		switch {
		case errors.Is(err, catalog.ErrAutomaticDisabled):
			return "off", nil
		case errors.Is(err, catalog.ErrAutomaticBudget):
			return "budget", nil
		case errors.Is(err, catalog.ErrAutomaticCooldown):
			return "cooldown_or_oversized_seed", nil
		case errors.Is(err, catalog.ErrStale), errors.Is(err, catalog.ErrBusy):
			return "topology_changed", nil
		default:
			return "", err
		}
	}
	if resultApply.Status == nil || !proto.Equal(resultApply.Status.Decision.GetId(), change) {
		return "", errors.New("Catalog returned a different automatic split decision")
	}
	if resultApply.Status.Decision.State == cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS {
		log.Printf("Catalog admitted automatic split %x for shard %d", id, input.Target.ShardId)
	}
	return "admitted", nil
}

func (n *Node) assessAutomaticLeader(ctx context.Context, route *cluster.ShardRoute, input splitAssessmentInput) (splitAssessment, error) {
	ctx, cancel := context.WithTimeout(ctx, splitAssessmentTimeout)
	defer cancel()
	type assessment struct {
		value splitAssessment
		err   error
	}
	replies := make(chan assessment, len(route.Replicas))
	for _, replica := range route.Replicas {
		go func() {
			id := replica.GetStore().GetStoreId()
			if id == n.cfg.StoreID {
				replies <- assessment{value: n.automaticAssessment(ctx, input)}
				return
			}
			if err := n.registerStorePeer(replica.Store); err != nil {
				replies <- assessment{err: err}
				return
			}
			peer := n.storePeer(id)
			if peer == nil {
				replies <- assessment{err: errors.New("Store endpoint unavailable")}
				return
			}
			var out splitAssessment
			err := postControl(ctx, peer.client, peer.origin, automaticAssessmentPath, input, &out)
			replies <- assessment{value: out, err: err}
		}()
	}
	var failure error
	var deferred splitAssessment
	for range route.Replicas {
		select {
		case <-ctx.Done():
			return splitAssessment{}, ctx.Err()
		case reply := <-replies:
			if reply.err != nil {
				failure = errors.Join(failure, reply.err)
			} else if reply.value.Recommendation != nil {
				return reply.value, nil
			} else if reply.value.Reason != splitReasonNames[splitNotLeader] {
				deferred = reply.value
			}
		}
	}
	if deferred.Reason != "" {
		return deferred, nil
	}
	return splitAssessment{}, errors.Join(errors.New("no automatic split assessment from a serving leader"), failure)
}

func (n *Node) serveAutomaticAssessment(w http.ResponseWriter, r *http.Request) {
	if !allowAutomatic(w, r, identity.StoreRole) {
		return
	}
	caller, _ := permit(r.Context(), identity.StoreRole)
	id, _ := caller.StoreID()
	if _, isSeed := n.cfg.SeedStores[id]; !isSeed {
		http.Error(w, "Catalog voter required", http.StatusForbidden)
		return
	}
	var input splitAssessmentInput
	if !readSplitInspection(w, r, &input) {
		return
	}
	if !validSplitProbeTarget(input.Target) || !input.Policy.valid() {
		writeAutomaticError(w, catalog.ErrInvalid)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), splitAssessmentTimeout)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()
	writeInspection(w, n.automaticAssessment(ctx, input))
}

func (n *Node) automaticAssessment(ctx context.Context, input splitAssessmentInput) splitAssessment {
	if local := n.localReplica(input.Target.ShardId); local == nil || !local.raft.IsLeader() {
		return splitAssessment{Reason: splitReasonNames[splitNotLeader]}
	}
	if !n.cfg.ExecuteSplits || n.splitSampler == nil {
		return splitAssessment{Reason: splitReasonNames[splitOff]}
	}
	unavailable := splitAssessment{Reason: splitReasonNames[splitUnavailable]}
	if !n.splitAssessing.CompareAndSwap(false, true) {
		return unavailable
	}
	defer n.splitAssessing.Store(false)
	rec, reason := n.assessSplit(ctx, input)
	n.splitSampler.mu.Lock()
	n.splitSampler.assessments[reason]++
	n.splitSampler.mu.Unlock()
	return splitAssessment{Reason: splitReasonNames[reason], Recommendation: rec}
}

func (n *Node) planAutomaticPlacement(ctx context.Context, policy *catalog.AutomaticPolicy, route *cluster.ShardRoute, lag uint64) (uint64, uint64) {
	if len(policy.Destinations) == 0 {
		return 0, 0
	}
	voters, effectiveVoters := n.catalog.AutomaticVoterCounts()
	assigned := make(map[uint64]bool)
	from := uint64(0)
	for _, replica := range route.Replicas {
		id := replica.Store.StoreId
		assigned[id] = true
		if from == 0 || effectiveVoters[id] > effectiveVoters[from] ||
			(effectiveVoters[id] == effectiveVoters[from] && (voters[id] > voters[from] || (voters[id] == voters[from] && id < from))) {
			from = id
		}
	}
	destinations := slices.Clone(policy.Destinations)
	slices.SortFunc(destinations, func(a, b uint64) int {
		if a == b {
			return 0
		}
		if effectiveVoters[a] < effectiveVoters[b] ||
			(effectiveVoters[a] == effectiveVoters[b] && (voters[a] < voters[b] || (voters[a] == voters[b] && a < b))) {
			return -1
		}
		return 1
	})
	reasons := make([]splitReason, len(destinations))
	var checks sync.WaitGroup
	for i, id := range destinations {
		if !assigned[id] && effectiveVoters[id] < effectiveVoters[from] && voters[id] < voters[from] &&
			n.catalog.CanPlanAutomaticPlacement(route.Target, from, id) {
			checks.Go(func() { reasons[i] = n.placementDestination(ctx, id, lag) })
		}
	}
	checks.Wait()
	for i, id := range destinations {
		if reasons[i] == splitRecommended {
			return from, id
		}
	}
	return 0, 0
}

func (n *Node) placementDestination(ctx context.Context, id, lag uint64) splitReason {
	store := n.catalog.Store(id)
	if store == nil || n.registerStorePeer(store) != nil {
		return splitUnavailable
	}
	return n.probeSplitStore(ctx, id, splitProbeInput{Destination: true, NeedBytes: moveStagingBytes, MaxLag: lag})
}

func (n *Node) reconcileAutomaticPlacement(ctx context.Context, term uint64, p *catalog.AutomaticPolicy, enabled bool,
	entry catalog.AutomaticWork,
) error {
	note := n.checkAutomaticPlacement(ctx, p, enabled, entry)
	if note == catalog.PlacementPending {
		_, err := n.proposeAutomatic(ctx, term, catalog.AutomaticCommandInput{
			Action: catalog.AdmitAutomaticMove, Revision: p.Revision, ID: entry.ID,
		})
		switch {
		case err == nil:
			if n.operations != nil {
				n.operations.recordAutomatic("placement_admitted")
			}
			return nil
		case errors.Is(err, catalog.ErrBusy):
			note = catalog.PlacementBusy
		case errors.Is(err, catalog.ErrAutomaticDisabled):
			note = catalog.PlacementDisabled
		case errors.Is(err, catalog.ErrAutomaticBudget), errors.Is(err, catalog.ErrExhausted):
			note = catalog.PlacementBudget
		case errors.Is(err, catalog.ErrStale):
			note = catalog.PlacementNoBenefit
		default:
			return err
		}
	}
	if note == entry.Note {
		return nil
	}
	_, err := n.proposeAutomatic(ctx, term, catalog.AutomaticCommandInput{
		Action: catalog.NoteAutomaticPlacement, Revision: p.Revision, ID: entry.ID, Note: note,
	})
	if err == nil && n.operations != nil {
		n.operations.recordAutomatic("placement_" + string(note))
	}
	return err
}

func (n *Node) checkAutomaticPlacement(ctx context.Context, p *catalog.AutomaticPolicy, enabled bool, entry catalog.AutomaticWork) catalog.PlacementNote {
	if !proto.Equal(n.catalog.Route(entry.Parent.Target.ShardId), entry.Parent) ||
		!proto.Equal(n.catalog.Route(entry.Child.Target.ShardId), entry.Child) {
		return catalog.PlacementSuperseded
	}
	if !enabled || !slices.Contains(p.Destinations, entry.Placement.Destination) {
		return catalog.PlacementDisabled
	}
	if !n.catalog.AutomaticMoveReducesPeak(entry.Placement.SourceStore, entry.Placement.Destination) {
		return catalog.PlacementNoBenefit
	}
	var policy splitPolicy
	if json.Unmarshal(p.Model, &policy) != nil || !policy.valid() {
		return catalog.PlacementUnhealthy
	}
	lag := policy.MaxReplicaLag
	probe := n.splitCatalogProbe(ctx, splitProbeInput{Target: entry.Child.Target, Catalog: true, MaxLag: lag})
	if probe.Reason == splitTopologyBusy {
		return catalog.PlacementBusy
	}
	if probe.Reason != splitRecommended || !proto.Equal(probe.Route, entry.Child) {
		return catalog.PlacementUnhealthy
	}
	// A new Catalog leader need not host either data group or have cached
	// its Store peers. Reconnect from the exact published assignment.
	for _, replica := range entry.Child.Replicas {
		if err := n.registerStorePeer(replica.Store); err != nil {
			return catalog.PlacementUnhealthy
		}
	}
	switch n.automaticGroupFit(ctx, entry.Child, lag, true) {
	case splitSeedSize:
		return catalog.PlacementCapacity
	case splitRecommended:
	default:
		return catalog.PlacementUnhealthy
	}
	if n.automaticGroupFit(ctx, entry.Parent, lag, false) != splitRecommended {
		return catalog.PlacementUnhealthy
	}
	for _, reason := range []splitReason{
		n.splitPlacementHeadroom(ctx, entry.Child, moveStagingBytes, lag),
		n.placementDestination(ctx, entry.Placement.Destination, lag),
	} {
		if reason == splitHeadroom {
			return catalog.PlacementCapacity
		}
		if reason != splitRecommended {
			return catalog.PlacementUnhealthy
		}
	}
	if n.splitMaintenanceActive() {
		return catalog.PlacementUnhealthy
	}
	return catalog.PlacementPending
}

func (n *Node) automaticGroupFit(ctx context.Context, route *cluster.ShardRoute, lag uint64, transfer bool) splitReason {
	if len(route.Replicas) < 3 || len(route.Replicas) > maxSplitStoreCount {
		return splitUnhealthy
	}
	input := splitProbeInput{Target: route.Target, MaxLag: lag, LeaderRoute: route, Transfer: transfer}
	results := make([]splitReason, len(route.Replicas))
	var checks sync.WaitGroup
	for i, replica := range route.Replicas {
		checks.Go(func() { results[i] = n.probeSplitStore(ctx, replica.Store.StoreId, input) })
	}
	checks.Wait()
	for _, reason := range results {
		if reason == splitRecommended || reason == splitSeedSize {
			return reason
		}
	}
	return splitUnhealthy
}

type automaticFenceRequest struct {
	Step   *cluster.TopologyStepId `json:"step"`
	Target *cluster.ShardTarget    `json:"target"`
}

func (n *Node) serveAutomaticFence(w http.ResponseWriter, r *http.Request) {
	if !allowAutomatic(w, r, identity.StoreRole) {
		return
	}
	var input automaticFenceRequest
	if !readSplitInspection(w, r, &input) {
		return
	}
	caller, _ := permit(r.Context(), identity.StoreRole)
	store, _ := caller.StoreID()
	ctx, cancel := context.WithTimeout(r.Context(), catalogControlHop)
	defer cancel()
	stop := context.AfterFunc(n.ctx, cancel)
	defer stop()
	result, err := n.automaticFence(ctx, store, input)
	if err != nil {
		writeAutomaticError(w, err)
		return
	}
	writeInspection(w, result)
}

func (n *Node) automaticFence(ctx context.Context, store uint64, request automaticFenceRequest) (catalog.AutomaticFence, error) {
	if err := n.catalogBarrier(ctx); err != nil {
		return catalog.AutomaticFence{}, err
	}
	result, err := n.catalog.AutomaticFence(store, request.Step, request.Target)
	if err != nil || !result.Automatic || time.Now().Unix() >= result.FenceUntil {
		return result, err
	}
	var policy splitPolicy
	if json.Unmarshal(result.Policy, &policy) != nil || !policy.valid() || n.splitMaintenanceActive() ||
		!splitLeaderHealthy(ctx, n.localReplica(catalogGroupID), policy.MaxReplicaLag, nil) {
		return catalog.AutomaticFence{}, errors.New("Catalog not ready for automatic fencing")
	}
	return result, nil
}

func (n *Node) readAutomaticFence(ctx context.Context, step *cluster.TopologyStep) (catalog.AutomaticFence, error) {
	input := automaticFenceRequest{Step: step.Id, Target: step.Source.Target}
	if local := n.localReplica(catalogGroupID); local != nil && local.raft.IsLeader() {
		return n.automaticFence(ctx, n.cfg.StoreID, input)
	}
	var output catalog.AutomaticFence
	err := n.callCatalogControl(ctx, automaticFencePath, input, &output)
	return output, err
}

type splitFenceGuard struct {
	until    int64
	revision uint64
	lag      uint64
	maxSeed  uint64
	minBytes uint64
	freshTil time.Time
	epoch    splitSampleEpoch
}

func (g *splitFenceGuard) expired() bool { return g != nil && time.Now().Unix() >= g.until }

func (n *Node) prepareAutomaticFence(ctx context.Context, parent *raftReplica, step *cluster.TopologyStep) (*splitFenceGuard, error) {
	check, err := n.readAutomaticFence(ctx, step)
	if err != nil || !check.Automatic {
		return nil, err
	}
	guard := &splitFenceGuard{until: check.FenceUntil, revision: check.Revision}
	if guard.expired() {
		return guard, nil
	}
	if !n.cfg.ExecuteSplits || n.splitSampler == nil || n.splitMaintenanceActive() {
		return nil, errors.New("automatic fencing requires execute mode, active sampling, and no conflicting Store maintenance")
	}
	input, err := automaticInput(check.Policy, check.Evidence, step.Source.Target)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(check.Route, step.Source) ||
		!splitLeaderHealthy(ctx, parent, input.Policy.MaxReplicaLag, check.Route) {
		return nil, errors.New("automatic fence could not confirm the admitted serving route and current quorum")
	}
	epoch, serving := localSplitEpoch(parent, step.Source.Target)
	if !serving {
		return nil, errors.New("automatic fence source is not serving")
	}
	windows, through := n.splitSampler.recent(step.Source.Target.ShardId, epoch)
	models, reason := modelSplitWindows(windows, input.Policy, splitWindowDuration.Seconds())
	if reason != splitRecommended {
		return nil, fmt.Errorf("automatic fence: %s", splitReasonNames[reason])
	}
	if reason = input.Evidence.check(check.Route, time.Now(), splitWindowDuration); reason != splitRecommended {
		return nil, fmt.Errorf("automatic fence: %s", splitReasonNames[reason])
	}
	if _, reason = evaluateSplit(step.GetChild().GetRange().GetStart(), models, input.Policy, input.Evidence,
		n.cfg.StoreID, splitWindowDuration.Seconds()); reason != splitRecommended {
		return nil, fmt.Errorf("automatic fence boundary: %s", splitReasonNames[reason])
	}
	if h := input.Policy.Hysteresis; h != nil {
		if !h.withDefaultMode(n.cfg.TrafficSplitMode).executeEnabled() {
			return nil, errors.New("automatic size policy is disabled")
		}
		guard.minBytes = h.SplitBytesThreshold
	}
	guard.lag, guard.maxSeed = input.Policy.MaxReplicaLag, input.Policy.MaxSeedBytes
	guard.epoch = epoch
	guard.freshTil = through.Add(splitWindowDuration)
	if evidenceUntil := input.Evidence.MeasuredAt.Add(2 * splitWindowDuration); evidenceUntil.Before(guard.freshTil) {
		guard.freshTil = evidenceUntil
	}
	return guard, nil
}

func (n *Node) confirmAutomaticFence(ctx context.Context, step *cluster.TopologyStep, guard *splitFenceGuard) error {
	if n.splitMaintenanceActive() || !time.Now().Before(guard.freshTil) {
		return errors.New("automatic fence maintenance or freshness check did not pass")
	}
	check, err := n.readAutomaticFence(ctx, step)
	if err != nil {
		return err
	}
	if !check.Automatic || check.Revision != guard.revision || !proto.Equal(check.Route, step.Source) ||
		!time.Now().Before(guard.freshTil) || n.splitMaintenanceActive() {
		return errors.New("automatic fence policy, range or resource evidence changed")
	}
	return nil
}
