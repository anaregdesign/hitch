package node

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/catalog"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
	"github.com/anaregdesign/tarp"
	"google.golang.org/protobuf/proto"
)

type testSplitAuthority struct {
	change     *cluster.TopologyChange
	statusErr  error
	dispatched [][]byte
	accept     bool
}

func (a *testSplitAuthority) splitStatus(_ context.Context, _ *cluster.TopologyChangeId) (*cluster.TopologyChange, error) {
	if a.statusErr != nil {
		return nil, a.statusErr
	}
	if a.change == nil {
		return nil, catalog.ErrNotFound
	}
	return proto.CloneOf(a.change), nil
}

func (a *testSplitAuthority) submitSplit(_ context.Context, request *cluster.SubmitTopologyChangeRequest) (*cluster.TopologyChange, error) {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(request)
	if err != nil {
		return nil, err
	}
	a.dispatched = append(a.dispatched, raw)
	if a.accept {
		a.change = &cluster.TopologyChange{
			Id: request.Id, State: cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS,
		}
	}
	return nil, context.DeadlineExceeded // This is ambiguous whether or not admission committed.
}

func TestPrivateSplitJournalResumesExactRequestAndStopsNewSubmissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "split-journal")
	var db *tarp.DB
	open := func() *splitSubmissionJournal {
		t.Helper()
		if db != nil {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		}
		var err error
		db, err = tarp.Open(path, tarp.Options{})
		if err != nil {
			t.Fatal(err)
		}
		return &splitSubmissionJournal{db: db}
	}
	j := open()
	t.Cleanup(func() { _ = db.Close() })
	ctx := t.Context()
	target := testSplitRoute().Target
	boundary := mvcc.PhysicalPosition(1, []byte{'m', 0})
	request, err := j.stage(target, boundary)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := db.Get(splitIntentKey)
	if err != nil {
		t.Fatal(err)
	}
	target.RangeEpoch++
	boundary[4] = 'z'
	if _, err := j.stage(target, boundary); !errors.Is(err, errSplitSubmissionPending) {
		t.Fatalf("a pending request was replaced: %v", err)
	}

	authority := &testSplitAuthority{}
	enabled := true
	isEnabled := func() bool { return enabled }
	checks := 0
	check := func(_ context.Context, candidate *cluster.SubmitTopologyChangeRequest) error {
		checks++
		if !proto.Equal(candidate, request) {
			t.Fatalf("recheck used a new or changed candidate: %v", candidate)
		}
		return nil
	}
	if _, err := j.resume(ctx, authority, isEnabled, check); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ambiguous response was discarded: %v", err)
	}
	j = open()
	enabled = false
	if _, err := j.resume(ctx, authority, isEnabled, check); !errors.Is(err, errSplitSubmissionDisabled) {
		t.Fatalf("disabled journal replayed a missing operation: %v", err)
	}
	enabled = true
	unverified := errors.New("current quorum or samples no longer pass")
	if _, err := j.resume(ctx, authority, isEnabled, func(context.Context, *cluster.SubmitTopologyChangeRequest) error {
		return unverified
	}); !errors.Is(err, unverified) {
		t.Fatalf("replay did not revalidate the exact request: %v", err)
	}
	if _, err := j.resume(ctx, authority, isEnabled, func(context.Context, *cluster.SubmitTopologyChangeRequest) error {
		enabled = false
		return nil
	}); !errors.Is(err, errSplitSubmissionDisabled) {
		t.Fatalf("disable during recheck did not stop the send: %v", err)
	}
	enabled = true
	authority.statusErr = context.DeadlineExceeded
	if _, err := j.resume(ctx, authority, isEnabled, check); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("failed inspection became a new submission: %v", err)
	}
	authority.statusErr, authority.accept = nil, true
	if _, err := j.resume(ctx, authority, isEnabled, check); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost accepted response was not ambiguous: %v", err)
	}
	if checks != 2 || len(authority.dispatched) != 2 {
		t.Fatalf("expected only the two rechecked submissions, checks=%d sends=%d", checks, len(authority.dispatched))
	}
	for _, sent := range authority.dispatched {
		if !bytes.Equal(sent, raw) {
			t.Fatal("replayed request bytes differ from durable intent")
		}
	}
	j = open()
	enabled = false
	if result, err := j.resume(ctx, authority, isEnabled, check); err != nil ||
		result.GetState() != cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS {
		t.Fatalf("disabling stopped inspection of an accepted operation: %v, %v", result, err)
	}
	authority.change.State = cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_FAILED
	authority.change.Detail = "encoded seed rejected before fencing"
	failed := proto.CloneOf(authority.change)
	authority.change.Id.RequestId[0] ^= 1
	if _, err := j.resume(ctx, authority, isEnabled, check); err == nil {
		t.Fatal("accepted a different operation's terminal status")
	}
	if pending, err := db.Get(splitIntentKey); err != nil || !bytes.Equal(pending, raw) {
		t.Fatalf("a nonmatching status changed the pending intent: %v", err)
	}
	authority.change = failed
	if got, err := j.resume(ctx, authority, isEnabled, check); err != nil || !proto.Equal(got, authority.change) {
		t.Fatalf("original terminal outcome lost: %v, %v", got, err)
	}
	if _, err := db.Get(splitIntentKey); !errors.Is(err, tarp.ErrNotFound) || len(authority.dispatched) != 2 {
		t.Fatal("terminal result left a pending send or generated a replacement")
	}
	j = open()
	next, err := j.stage(target, boundary)
	if err != nil || proto.Equal(next.GetId(), failed.Id) {
		t.Fatalf("reopened journal did not allow a new intent with a new ID: %v", err)
	}
}
