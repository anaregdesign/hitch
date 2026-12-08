package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

const tierClients = 24

type tierLoadPhase struct {
	Name       string                `json:"name"`
	Rate       int                   `json:"offered_per_second"`
	Duration   int64                 `json:"offer_duration_ms"`
	DrainMS    int64                 `json:"drain_ms"`
	Pending    int                   `json:"driver_peak_in_flight"`
	BusySlots  int                   `json:"offers_with_full_driver"`
	LateOffers int                   `json:"late_offers"`
	Counts     tierCounts            `json:"counts"`
	ByKind     map[string]tierCounts `json:"by_kind"`
	attempts   []tierAttempt
}

func TestTier2Overload(t *testing.T) {
	tierRun(t, "gate3-overload", func(ctx context.Context, t *testing.T, dir string, evidence map[string]any) {
		f := newTierFixture(ctx, t, dir, true, false, false, false)
		f.checkPairRoutes(ctx)
		readKey := []byte{0x10, 's'}
		put(t, ctx, f.direct, readKey, readKey)
		epoch := time.Now()
		var phases []tierLoadPhase
		var all []tierAttempt
		record := func(p tierLoadPhase) {
			phases = append(phases, p)
			all = append(all, p.attempts...)
			evidence["phases"] = phases
		}
		saturated := func(p tierLoadPhase) bool {
			return p.Pending == tierClients && p.BusySlots*20 >= p.Counts.Offered
		}
		var lower, upper int
		for _, rate := range []int{12, 24, 48, 96, 192, 384, 768, 1536} {
			phase := f.loadPhase(ctx, epoch, fmt.Sprintf("calibrate-%d", rate), rate, 1500*time.Millisecond, readKey)
			record(phase)
			if saturated(phase) {
				upper = rate
				break
			}
			lower = rate
		}
		if lower == 0 || upper == 0 {
			t.Fatal("did not observe the saturation knee within the bounded calibration")
		}
		for upper*4 > lower*5 {
			rate := (upper + lower) / 2
			if rate == lower {
				break
			}
			phase := f.loadPhase(ctx, epoch, fmt.Sprintf("refine-%d", rate), rate, 1500*time.Millisecond, readKey)
			record(phase)
			if saturated(phase) {
				upper = rate
			} else {
				lower = rate
			}
		}
		for id := uint64(1); id <= 3; id++ {
			f.waitStoreReady(ctx, f.stores[id])
		}
		tierSleep(ctx, 500*time.Millisecond)
		waitGet(t, ctx, f.direct, readKey)
		normal := max(6, lower/4)
		baseline := f.loadPhase(ctx, epoch, "baseline", normal, 3*time.Second, readKey)
		record(baseline)
		overload := f.loadPhase(ctx, epoch, "overload", 3*lower, 3*time.Second, readKey)
		record(overload)
		recovery := f.loadPhase(ctx, epoch, "recovery", normal, 3*time.Second, readKey)
		record(recovery)

		burst := make([]tierAttempt, tierClients)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range burst {
			wg.Go(func() {
				<-start
				burst[i] = f.hotAttempt(ctx, epoch, "burst", i, "2pc", readKey)
			})
		}
		close(start)
		wg.Wait()
		burstCounts := tierCountsFor(tierClients, burst)
		evidence["24_client_2pc_burst"] = burstCounts
		all = append(all, burst...)
		evidence["saturation_knee_offers_per_s"] = []int{lower, upper}
		evidence["24_client_2pc_burst_wire_outcomes"] = f.wireOutcomes(burst)
		evidence["attempts"] = all

		if baseline.Counts.Attempted*100 < baseline.Counts.Offered*95 || baseline.Counts.Outcomes["ACK"] == 0 ||
			baseline.ByKind["2pc"].Outcomes["ACK"] == 0 {
			t.Errorf("invalid unsaturated baseline: %+v", baseline.Counts)
		}
		if overload.Pending != tierClients || overload.ByKind["2pc"].Attempted < tierClients ||
			overload.ByKind["2pc"].Outcomes["ACK"] == 0 || burstCounts.Outcomes["ACK"] == 0 ||
			overload.Counts.Outcomes["conflict"]+overload.Counts.Outcomes["busy"] == 0 {
			t.Errorf("overload did not exhibit bounded admission pressure and 2PC progress: %+v, 24-client burst %+v",
				overload.Counts, burstCounts)
		}
		if overload.Counts.Outcomes["unknown"]*100 > 2*overload.Counts.Attempted || overload.DrainMS > 2250 {
			t.Errorf("overload ambiguity or drain exceeded the fixture budget: %+v, drain %dms", overload.Counts, overload.DrainMS)
		}
		if c := overload.Counts.Outcomes; (c["unavailable"]+c["timeout"]+c["aborted"]+c["canceled"])*100 > 10*overload.Counts.Attempted {
			t.Errorf("overload returned generic failures rather than bounded busy/conflict: %+v", c)
		}
		if recovery.Counts.Outcomes["ACK"]*100 < baseline.Counts.Outcomes["ACK"]*80 ||
			recovery.Counts.P95MS > 1.5*baseline.Counts.P95MS+25 || recovery.ByKind["2pc"].Outcomes["ACK"] == 0 {
			t.Errorf("offered load returned to %d/s but throughput or p95 did not recover: before %+v after %+v",
				normal, baseline.Counts, recovery.Counts)
		}
		if counts := tierCountsFor(len(all), all); counts.MaxMS > 2250 || counts.Outcomes["unexpected"] != 0 {
			t.Errorf("unbounded or unexpected overload result: %+v", counts)
		}
		lost, partial, unresolved := f.verifyPairs(ctx, all)
		evidence["lost_ack_reads"], evidence["partial_pair_reads"], evidence["unresolved"] = lost, partial, unresolved
	})
}

func (f *tierFixture) wireOutcomes(attempts []tierAttempt) map[string]int {
	counts := make(map[string]int)
	for _, a := range attempts {
		for _, event := range f.wire.forKey(a.write.key) {
			counts[event.Procedure+"/"+event.Outcome]++
		}
	}
	return counts
}

func (f *tierFixture) loadPhase(ctx context.Context, epoch time.Time, name string, rate int, duration time.Duration, readKey []byte) tierLoadPhase {
	slots := make(chan struct{}, tierClients)
	offered := int(int64(rate) * duration.Nanoseconds() / int64(time.Second))
	p := tierLoadPhase{Name: name, Rate: rate, Duration: duration.Milliseconds(), ByKind: make(map[string]tierCounts)}
	var wg sync.WaitGroup
	var mu sync.Mutex
	offers := make(map[string]int)
	start := time.Now()
	for i := range offered {
		next := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		if delay := time.Until(next); delay > 0 && !tierSleep(ctx, delay) {
			break
		}
		kind := []string{"1pc", "2pc", "scan"}[i%3]
		offers[kind]++
		// A late scheduler cannot make up missed offers as a burst.
		if time.Since(next) > 35*time.Millisecond {
			p.LateOffers++
			continue
		}
		select {
		case slots <- struct{}{}:
			p.Pending = max(p.Pending, len(slots))
			wg.Go(func() {
				defer func() { <-slots }()
				a := f.hotAttempt(ctx, epoch, name, i, kind, readKey)
				mu.Lock()
				p.attempts = append(p.attempts, a)
				mu.Unlock()
			})
		default:
			p.BusySlots++
		}
	}
	if delay := time.Until(start.Add(duration)); delay > 0 {
		tierSleep(ctx, delay)
	}
	drain := time.Now()
	wg.Wait()
	p.DrainMS = time.Since(drain).Milliseconds()
	p.Counts = tierCountsFor(offers["1pc"]+offers["2pc"]+offers["scan"], p.attempts)
	for kind, offered := range offers {
		var attempts []tierAttempt
		for _, a := range p.attempts {
			if a.Operation == kind {
				attempts = append(attempts, a)
			}
		}
		p.ByKind[kind] = tierCountsFor(offered, attempts)
	}
	return p
}

func (f *tierFixture) hotAttempt(ctx context.Context, epoch time.Time, phase string, seq int, kind string, readKey []byte) tierAttempt {
	var entry *receiptWrite
	var request *kv.ApplyRequest
	if kind != "scan" {
		write := f.pair(phase, seq, kind == "2pc")
		entry, request = &write, write.request()
		request.Mutations = append(request.Mutations, tierMutation([]byte{0x20, 'h'}, write.value))
		if kind == "2pc" {
			request.Mutations = append(request.Mutations, tierMutation([]byte{0xf0, 'h'}, write.value))
		}
	}
	space, path := f.direct, "Direct"
	if seq%2 != 0 {
		space, path = f.gateway, "Gateway"
	}
	return tierAttemptOne(ctx, epoch, space, path, kind, readKey, entry, request)
}
