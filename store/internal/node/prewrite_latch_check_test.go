package node

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

// Count calls to the same state methods used by the production latch path.
type prewriteProbe struct {
	events  []string
	changed chan struct{}
	check   func(subscribed bool) (mvcc.PrewritePrecheck, error)
}

func (p *prewriteProbe) SubscribeStateChange() <-chan struct{} {
	p.events = append(p.events, "subscribe")
	p.changed = make(chan struct{})
	return p.changed
}

func (p *prewriteProbe) CheckPrewriteLocal(context.Context, *cluster.PrewriteRequest) (mvcc.PrewritePrecheck, error) {
	p.events = append(p.events, "check")
	return p.check(p.changed != nil)
}

func TestPrewriteImmediateLatchChecksOnce(t *testing.T) {
	for _, outcome := range []string{"propose", "conflict", "blocked", "error"} {
		t.Run(outcome, func(t *testing.T) {
			var table keyLatchTable
			keys := []string{"a", "b", "c"}
			var state prewriteProbe
			state.check = func(subscribed bool) (mvcc.PrewritePrecheck, error) {
				if subscribed && len(table.held) != len(keys) {
					t.Fatal("checked before acquiring every key")
				}
				switch outcome {
				case "conflict":
					return mvcc.PrewritePrecheck{}, mvcc.ErrTxnConflict
				case "blocked":
					if subscribed {
						close(state.changed) // Publication during the check must wake the caller.
					}
					return mvcc.PrewritePrecheck{Blocking: []mvcc.BlockingIntentGroup{{}}}, nil
				case "error":
					return mvcc.PrewritePrecheck{}, mvcc.ErrTooLarge
				default:
					return mvcc.PrewritePrecheck{}, nil
				}
			}
			got, err := table.checkPrewrite(t.Context(), keys, &state, &cluster.PrewriteRequest{})
			if !slices.Equal(state.events, []string{"subscribe", "check"}) {
				t.Fatalf("uncontended events = %v, want one subscribed check", state.events)
			}
			wantErr := map[string]error{"conflict": mvcc.ErrTxnConflict, "error": mvcc.ErrTooLarge}[outcome]
			if !errors.Is(err, wantErr) || (got.release != nil) != (outcome == "propose") {
				t.Fatalf("release=%t, err=%v", got.release != nil, err)
			}
			if outcome == "propose" {
				if len(table.held) != len(keys) {
					t.Fatal("keys released before proposal")
				}
				got.release()
				got.release()
			}
			if outcome == "blocked" {
				if len(got.blocking) != 1 || got.changed != state.changed {
					t.Fatal("lost the blocking intent or subscription")
				}
				select {
				case <-got.changed:
				default:
					t.Fatal("missed state change during check")
				}
			}
			if len(table.held) != 0 || len(table.waiters) != 0 {
				t.Fatal("leaked latches or waiters")
			}
		})
	}
}

func TestPrewriteContendedLatchChecksBeforeWaiting(t *testing.T) {
	for _, outcome := range []string{"early_conflict", "full", "cancel", "late_conflict", "propose"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var table keyLatchTable
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				release, err := table.acquire(ctx, []string{"b"}, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer release()
				full := outcome == "early_conflict" || outcome == "full"
				if full {
					table.waiters = map[string]int{"b": maxPrewriteLatchWaitersPerKey}
				}
				var state prewriteProbe
				state.check = func(subscribed bool) (mvcc.PrewritePrecheck, error) {
					if !table.mu.TryLock() {
						t.Error("MVCC check held table mutex")
					} else {
						defer table.mu.Unlock()
					}
					if !subscribed && len(table.held) != 1 {
						t.Error("pre-latch check retained the partial prefix")
					}
					if subscribed && len(table.held) != 3 {
						t.Error("post-latch check lacks the full key set")
					}
					if outcome == "early_conflict" || (subscribed && outcome == "late_conflict") {
						return mvcc.PrewritePrecheck{}, mvcc.ErrTxnConflict
					}
					return mvcc.PrewritePrecheck{}, nil
				}
				done := make(chan error, 1)
				go func() {
					got, err := table.checkPrewrite(ctx, []string{"a", "b", "c"}, &state, &cluster.PrewriteRequest{})
					if got.release != nil {
						got.release()
					}
					done <- err
				}()
				synctest.Wait()
				if !slices.Equal(state.events, []string{"check"}) {
					t.Fatalf("events before wake = %v", state.events)
				}
				if full {
					if len(done) != 1 || len(table.held) != 1 || table.waiters["b"] != maxPrewriteLatchWaitersPerKey {
						t.Fatal("early rejection blocked, leaked a key or changed the waiter count")
					}
					delete(table.waiters, "b")
				} else if table.waiters["b"] != 1 || len(done) != 0 {
					t.Fatal("expected one waiter on the contended key")
				}
				if outcome == "cancel" {
					cancel()
					synctest.Wait()
					if len(table.held) != 1 || len(table.waiters) != 0 {
						t.Fatal("canceled waiter leaked its prefix or waiter slot")
					}
				}
				release()
				wantErr := map[string]error{"early_conflict": mvcc.ErrTxnConflict, "late_conflict": mvcc.ErrTxnConflict,
					"full": errPrewriteLatchFull, "cancel": context.Canceled}[outcome]
				if err := <-done; !errors.Is(err, wantErr) {
					t.Fatalf("got %v, want %v", err, wantErr)
				}
				want := []string{"check"}
				if outcome == "propose" || outcome == "late_conflict" {
					want = append(want, "subscribe", "check")
				}
				if !slices.Equal(state.events, want) || len(table.held) != 0 || len(table.waiters) != 0 {
					t.Fatalf("events = %v, held = %v, waiters = %v", state.events, table.held, table.waiters)
				}
			})
		})
	}
}
