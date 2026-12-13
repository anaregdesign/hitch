package catalog

import (
	"errors"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"google.golang.org/protobuf/proto"
)

func (f *testCatalog) automatic(input AutomaticCommandInput) (AutomaticCommandResult, error) {
	f.t.Helper()
	if input.Now == 0 {
		input.Now = 100
	}
	command, err := AutomaticCommand(input)
	if err != nil {
		return AutomaticCommandResult{}, err
	}
	return DecodeAutomatic(f.apply(command))
}

func automaticFixturePolicy(target *cluster.ShardTarget) *AutomaticPolicy {
	return &AutomaticPolicy{
		Enabled: true,
		Limits: AutomaticLimits{
			Operations: 8, OperationBytes: 512 << 10, Shards: 8, Active: 2, PerStore: 1, CooldownSecs: 10, FenceSecs: 20,
		},
		Model: []byte("{}"), Evidence: []AutomaticEvidence{{Target: target, Body: []byte("{}")}},
	}
}

func TestAutomaticPlacementSurvivesPublicationDisableAndCatalogRestore(t *testing.T) {
	f := openTestCatalog(t)
	target := f.machine.Route(2).Target
	if _, err := f.submit(&cluster.SubmitTopologyChangeRequest{Id: topologyID(4),
		Change: &cluster.SubmitTopologyChangeRequest_RegisterStore{RegisterStore: &cluster.StoreEndpoint{
			StoreId: 4, Origin: "https://store-4:2000",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	// The extra child voter at the source is not yet in the counts.
	// A gap of one suffices to plan, but not to move after publication.
	if f.machine.AutomaticMoveReducesPeak(1, 4) {
		t.Fatal("moving a single voter would only swap counts")
	}
	policy := automaticFixturePolicy(target)
	policy.Destinations = []uint64{4}
	result, err := f.automatic(AutomaticCommandInput{Action: ConfigureAutomatic, Policy: policy})
	if err != nil {
		t.Fatal(err)
	}
	split := AutomaticCommandInput{
		Action: AdmitAutomaticSplit, Revision: result.Revision, ID: AutomaticSplitID(target, result.Revision),
		Target: target, Boundary: []byte("default\x00m"), FromStore: 1, ToStore: 4,
	}
	result, err = f.automatic(split)
	if err != nil {
		t.Fatal(err)
	}
	splitID, moveID := result.Status.Decision.Id, result.Status.Placement.ID
	if _, err := f.report(1, &cluster.TopologyStepId{Change: splitID, Kind: fenceParent}); err != nil {
		t.Fatal(err)
	}
	for _, voter := range []uint64{1, 2} {
		if _, err := f.report(voter, &cluster.TopologyStepId{Change: splitID, Kind: bootstrapChild}); err != nil {
			t.Fatal(err)
		}
	}
	move := AutomaticCommandInput{Action: AdmitAutomaticMove, Revision: split.Revision, ID: split.ID}
	if _, err := f.automatic(move); !errors.Is(err, ErrBusy) {
		t.Fatalf("moved before all voters finished bootstrap: %v", err)
	}
	published, err := f.machine.AutomaticStatus(splitID)
	if err != nil || published.Decision.State != succeeded || published.Progress == "" {
		t.Fatalf("missing quorum publication and separate bootstrap diagnostic: %+v, %v", published, err)
	}
	stopped, err := f.automatic(AutomaticCommandInput{Action: ConfigureAutomatic, Revision: split.Revision})
	if err != nil {
		t.Fatal(err)
	}
	restored := openTestCatalog(t)
	f.snapshotTo(restored)
	f = restored
	if _, err := f.report(3, &cluster.TopologyStepId{Change: splitID, Kind: bootstrapChild}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.automatic(move); !errors.Is(err, ErrAutomaticDisabled) {
		t.Fatalf("stop did not fence new relocation admission: %v", err)
	}
	if _, err := f.automatic(AutomaticCommandInput{Action: NoteAutomaticPlacement, Revision: stopped.Revision,
		ID: split.ID, Note: PlacementDisabled}); err != nil {
		t.Fatal(err)
	}
	again, err := f.automatic(split)
	if err != nil || !proto.Equal(again.Status.Decision, published.Decision) || again.Status.Progress != "" {
		t.Fatalf("publication replay changed after disable and last bootstrap: %+v, %v", again, err)
	}
	changed := split
	changed.Boundary = []byte("default\x00n")
	if _, err := f.automatic(changed); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("same split identity accepted a different body: %v", err)
	}
	child := f.machine.Lookup(split.Boundary)
	moveChange := &cluster.TopologyChangeId{RequestId: moveID[:], ClusterIncarnation: testIncarnation}
	if _, err := f.submit(&cluster.SubmitTopologyChangeRequest{Id: moveChange,
		Change: &cluster.SubmitTopologyChangeRequest_MoveReplica{MoveReplica: &cluster.MoveReplica{
			Target: child.Target, SourceReplicaId: child.Replicas[0].ReplicaId, DestinationStoreId: 4,
		}},
	}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("manual request consumed reserved placement identity: %v", err)
	}
	enabled, err := f.automatic(AutomaticCommandInput{Action: ConfigureAutomatic, Revision: stopped.Revision, Policy: policy})
	if err != nil {
		t.Fatal(err)
	}
	move.Revision = enabled.Revision
	if !f.machine.AutomaticMoveReducesPeak(1, 4) {
		t.Fatal("moving the published child should balance two voters across two Stores")
	}
	if _, err := f.automatic(move); err != nil {
		t.Fatal(err)
	}
	if _, err := f.automatic(AutomaticCommandInput{Action: ConfigureAutomatic, Revision: enabled.Revision}); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		store uint64
		kind  cluster.TopologyStepKind
	}{{1, addLearner}, {1, promoteLearner}, {4, transferLeader}, {4, removeVoter}} {
		if _, err := f.report(step.store, &cluster.TopologyStepId{Change: moveChange, Kind: step.kind}); err != nil {
			t.Fatal(err)
		}
		// Current placement plus pending reservations must count each
		// eventual voter once, even between promotion and removal.
		_, projected := f.machine.AutomaticVoterCounts()
		for _, id := range []uint64{1, 4} {
			if got := projected[id]; got != 1 {
				t.Fatalf("after %s projected %d voters on Store %d, want 1", step.kind, got, id)
			}
		}
	}
	result, err = f.automatic(move)
	replaced := f.machine.Route(child.Target.ShardId)
	if err != nil || result.Status.PlacementState != "moved" || result.Status.PlacementNote != "" || replicaByStore(replaced, 1) != nil ||
		replicaByStore(replaced, 4) == nil || replicaByStore(f.machine.Route(2), 1) == nil ||
		!proto.Equal(replaced.Range, child.Range) || !proto.Equal(result.Status.Decision, published.Decision) {
		t.Fatalf("existing relocation did not finish independently of origin split: %+v, %v, %v", result, replaced, err)
	}
}

func TestAutomaticCooldownBindsBothPublishedRanges(t *testing.T) {
	f := openTestCatalog(t)
	parent := f.machine.Route(2).Target
	config, err := f.automatic(AutomaticCommandInput{Action: ConfigureAutomatic, Policy: automaticFixturePolicy(parent)})
	if err != nil {
		t.Fatal(err)
	}
	split := AutomaticCommandInput{Action: AdmitAutomaticSplit, Revision: config.Revision,
		ID: AutomaticSplitID(parent, config.Revision), Target: parent, Boundary: []byte("default\x00m"),
	}
	admitted, err := f.automatic(split)
	if err != nil {
		t.Fatal(err)
	}
	id := admitted.Status.Decision.Id
	if _, err := f.report(1, &cluster.TopologyStepId{Change: id, Kind: fenceParent}); err != nil {
		t.Fatal(err)
	}
	for _, voter := range []uint64{1, 2, 3} {
		if _, err := f.report(voter, &cluster.TopologyStepId{Change: id, Kind: bootstrapChild}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.automatic(AutomaticCommandInput{Action: SettleAutomaticSplit, Now: 140, ID: split.ID}); err != nil {
		t.Fatal(err)
	}
	policy := automaticFixturePolicy(f.machine.Route(2).Target)
	child := f.machine.Lookup(split.Boundary).Target
	policy.Evidence = append(policy.Evidence, AutomaticEvidence{Target: child, Body: []byte("{}")})
	fresh, err := f.automatic(AutomaticCommandInput{Action: ConfigureAutomatic, Now: 141, Revision: config.Revision, Policy: policy})
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range policy.Evidence {
		key := byte('j')
		if entry.Target.ShardId == child.ShardId {
			key = 'w'
		}
		attempt := AutomaticCommandInput{Action: AdmitAutomaticSplit, Now: 149, Revision: fresh.Revision,
			ID: AutomaticSplitID(entry.Target, fresh.Revision), Target: entry.Target, Boundary: []byte{'d', 'e', 'f', 'a', 'u', 'l', 't', 0, key},
		}
		if _, err := f.automatic(attempt); !errors.Is(err, ErrAutomaticCooldown) {
			t.Fatalf("published range %d escaped durable cooldown: %v", entry.Target.ShardId, err)
		}
	}
}
