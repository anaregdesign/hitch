package node

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"
)

func TestTimestampTurnsSealOnceAndBurnCancelledSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b timestampTurns
		base := t.Context()
		// Two independent allocations block in the transport. The next
		// three turns can share an RPC when one of these slots completes.
		release := make(chan struct{}, 2)
		type reservation struct {
			count uint32
			floor uint64
		}
		requests := make(chan reservation, 6)
		reserve := func(ctx context.Context, count uint32, floor uint64) (uint64, error) {
			requests <- reservation{count, floor}
			select {
			case <-release:
				return floor + 1, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		type result struct {
			first uint64
			err   error
		}
		start := func(ctx context.Context, count uint32, floor uint64) <-chan result {
			out := make(chan result, 1)
			go func() {
				first, err := b.allocate(base, ctx, count, floor, reserve)
				out <- result{first, err}
			}()
			synctest.Wait()
			return out
		}
		first, second := start(base, 1, 1), start(base, 1, 3)
		if (<-requests) != (reservation{1, 1}) || (<-requests) != (reservation{1, 3}) {
			t.Fatal("first two allocations stalled or combined")
		}
		a := start(base, 2, 30)
		cancelled, cancel := context.WithCancel(base)
		x := start(cancelled, 4, 1000)
		cancel()
		synctest.Wait()
		late, cancelLate := context.WithCancel(base)
		y := start(late, 1, 80)
		z := start(base, 3, 60)
		if len(requests) != 0 {
			t.Fatal("did not collect overlapping turns")
		}
		release <- struct{}{}
		synctest.Wait()
		if got := <-requests; got != (reservation{6, 80}) {
			t.Fatalf("reserved %+v, want six slots above maximum live floor 80", got)
		}
		cancelLate()
		synctest.Wait()
		close(release)
		if got := <-first; got.err != nil || got.first != 2 {
			t.Fatal(got)
		}
		if got := <-second; got.err != nil || got.first != 4 {
			t.Fatal(got)
		}
		if got := <-a; got.err != nil || got.first != 81 {
			t.Fatal(got)
		}
		if (<-x).err == nil || (<-y).err == nil {
			t.Fatal("cancelled turns received usable slots")
		}
		if got := <-z; got.err != nil || got.first != 84 {
			t.Fatalf("late cancellation reused a slot: %+v", got)
		}
		if got := <-start(base, 1, 200); got.err != nil || got.first != 201 || (<-requests) != (reservation{1, 200}) {
			t.Fatalf("future turn consumed an old reservation: %+v", got)
		}
		b.stop()
		if _, err := b.allocate(base, base, 1, 0, reserve); err == nil {
			t.Fatal("stopped allocator issued a timestamp")
		}
	})
}

func TestTimestampTurnsBoundedWaitFailureAndStop(t *testing.T) {
	for _, failure := range []string{"timeout", "error", "floor", "overflow", "stop"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := timestampTurns{active: 2}
				base := t.Context()
				replies := make(chan error, 2)
				calls := 0
				reserve := func(ctx context.Context, count uint32, floor uint64) (uint64, error) {
					calls++
					if count != 2 || floor != 77 {
						t.Errorf("unexpected reservation %d/%d", count, floor)
					}
					switch failure {
					case "error":
						return 0, errors.New("lost quorum")
					case "floor":
						return 77, nil
					case "overflow":
						return math.MaxUint64 - 1, nil
					default:
						<-ctx.Done()
						return 0, ctx.Err()
					}
				}
				for range 2 {
					go func() {
						_, err := b.allocate(base, base, 1, 77, reserve)
						replies <- err
					}()
				}
				synctest.Wait()
				if failure == "stop" {
					b.stop()
				} else {
					time.Sleep(turnCollectLimit)
					synctest.Wait()
					if calls != 1 {
						t.Fatalf("timed collection made %d reservations", calls)
					}
				}
				if <-replies == nil || <-replies == nil {
					t.Fatal("failed reservation returned a usable slot")
				}
				b.stop()
				if failure == "stop" && calls != 0 {
					t.Fatal("stop dispatched a pending group")
				}
			})
		})
	}
}
