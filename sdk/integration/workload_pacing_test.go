package integration

import (
	"context"
	"testing"
	"time"
)

type workloadOffers struct {
	scheduled int64
	busy      int64
	limited   int64
}

func workloadOfferCount(rate int64, duration time.Duration) int64 {
	return int64(duration/time.Second)*rate + int64(duration%time.Second)*rate/int64(time.Second)
}

func workloadOfferOffset(rate, slot int64) time.Duration {
	// Center each slot within its interval and do the arithmetic a second
	// at a time so large rates and long windows cannot overflow.
	seconds, offset := slot/rate, slot%rate
	return time.Duration(seconds)*time.Second + time.Duration((offset*int64(time.Second)+int64(time.Second)/2)/rate)
}

func latestWorkloadOffer(rate int64, elapsed time.Duration) int64 {
	seconds, nanos := int64(elapsed/time.Second), int64(elapsed%time.Second)
	// Invert the nanosecond-rounded midpoint. A negative remainder means
	// that the latest slot is still in the previous second.
	withinSecond := (nanos+1)*rate - 1 - int64(time.Second)/2
	if withinSecond < 0 {
		return seconds*rate - 1
	}
	return seconds*rate + withinSecond/int64(time.Second)
}

func paceWorkload(ctx context.Context, started time.Time, duration time.Duration, rate int, jobs chan<- struct{}, allLimited func() bool) workloadOffers {
	perSecond := int64(rate)
	end := started.Add(duration)
	offers := workloadOffers{scheduled: workloadOfferCount(perSecond, duration)}
	timer := time.NewTimer(time.Until(started.Add(workloadOfferOffset(perSecond, 0))))
	defer timer.Stop()
	for next := int64(0); next < offers.scheduled; {
		select {
		case <-ctx.Done():
			return offers
		case <-timer.C:
		}
		elapsed := time.Since(started)
		if elapsed >= duration || ctx.Err() != nil {
			break
		}
		// Discard expired slots. A delayed wake offers at most the latest
		// slot, and an unbuffered handoff never queues for a busy worker.
		slot := max(next, latestWorkloadOffer(perSecond, elapsed))
		if slot >= offers.scheduled {
			break
		}
		select {
		case jobs <- struct{}{}:
		default:
			if allLimited() {
				offers.limited++
			} else {
				offers.busy++
			}
		}
		next = slot + 1
		if next < offers.scheduled {
			timer.Reset(time.Until(started.Add(workloadOfferOffset(perSecond, next))))
		}
	}
	if remaining := time.Until(end); remaining > 0 {
		timer.Reset(remaining)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	return offers
}

func TestWorkloadOfferScheduleRespectsCap(t *testing.T) {
	for _, test := range []struct {
		rate     int64
		duration time.Duration
		want     int64
	}{
		{1, 1600 * time.Millisecond, 1},
		{5, 1300 * time.Millisecond, 6},
		{30, time.Second, 30},
		{int64(time.Second), time.Minute, int64(time.Minute)},
		{int64(time.Second) - 1, time.Minute, int64(time.Minute) - 60},
	} {
		count := workloadOfferCount(test.rate, test.duration)
		if count != test.want {
			t.Fatalf("rate %d over %s scheduled %d, want %d", test.rate, test.duration, count, test.want)
		}
		for _, slot := range []int64{0, count - 1} {
			offset := workloadOfferOffset(test.rate, slot)
			if offset >= test.duration || latestWorkloadOffer(test.rate, offset) != slot ||
				(slot > 0 && workloadOfferOffset(test.rate, slot-1) >= offset) {
				t.Fatalf("rate %d slot %d has invalid offset %s", test.rate, slot, offset)
			}
		}
	}
}

func TestWorkloadPacingDiscardsPastSlots(t *testing.T) {
	// Even a waiting worker must not receive a burst for the expired window.
	jobs := make(chan struct{}, 10)
	offers := paceWorkload(t.Context(), time.Now().Add(-time.Second), time.Second, 10, jobs, func() bool { return false })
	if offers.scheduled != 10 || offers.busy != 0 || offers.limited != 0 || len(jobs) != 0 {
		t.Fatalf("expired slots were offered or miscounted: %+v, dispatched=%d", offers, len(jobs))
	}
}

func TestWorkloadPacingCountsUnavailableWorkers(t *testing.T) {
	for _, capped := range []bool{false, true} {
		jobs := make(chan struct{}) // No worker is ready.
		offers := paceWorkload(t.Context(), time.Now(), 300*time.Millisecond, 10, jobs, func() bool { return capped })
		if offers.scheduled != 3 || offers.busy+offers.limited < 1 ||
			(capped && offers.busy != 0) || (!capped && offers.limited != 0) {
			t.Fatalf("unexpected count for capped=%t: %+v", capped, offers)
		}
	}
}
