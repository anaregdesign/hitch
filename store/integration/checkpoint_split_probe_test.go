package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
)

const (
	splitProbePause    = 200 * time.Millisecond
	splitProbeDeadline = 400 * time.Millisecond
	splitProbeValue    = "split probe"
)

type largeSplitProbes struct {
	client   kvv1connect.KVServiceClient
	series   []splitProbeSeries
	progress chan splitProbeSuccess
	stop     func()
}

type splitProbeSeries struct {
	rangeName, operation string
	key, value, revision []byte
	attempts             []splitProbeAttempt
}

type splitProbeAttempt struct {
	key, revision     []byte
	started, finished time.Time
	outcome           string
}

type splitProbeSuccess struct {
	series  int
	started time.Time
}

func startLargeSplitProbes(t *testing.T, ctx context.Context, f *fixture, upper, revision []byte) *largeSplitProbes {
	t.Helper()
	// Do not recreate any of the running data services.
	f.compose("up", "-d", "--no-build", "--no-deps", "gateway-1")
	client := topologyGateway(t, f.env)
	lower := []byte{0x60, 'r'}
	ready, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	awaitGateway(t, ready, client, lower)
	seed := backupPut(t, ready, client, "default", lower, splitProbeValue, &kv.Check{
		Key: lower, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
	})
	if len(seed.GetApplied().GetRevision()) == 0 {
		t.Fatalf("seed the unaffected split probe key: %v", seed)
	}
	probes := &largeSplitProbes{
		client: client,
		series: []splitProbeSeries{
			{rangeName: "control", operation: "get", key: lower, value: []byte(splitProbeValue), revision: seed.GetApplied().GetRevision()},
			{rangeName: "child", operation: "get", key: upper, value: []byte("receipt"), revision: revision},
			{rangeName: "control", operation: "scan", key: lower, value: []byte(splitProbeValue), revision: seed.GetApplied().GetRevision()},
			{rangeName: "child", operation: "scan", key: upper, value: []byte("receipt"), revision: revision},
			{rangeName: "control", operation: "apply", key: []byte{0x60, 'w'}, value: []byte(splitProbeValue)},
			{rangeName: "child", operation: "apply", key: []byte{0xa4, 'w'}, value: []byte(splitProbeValue)},
		},
		progress: make(chan splitProbeSuccess, 16),
	}
	done := make(chan struct{})
	var running sync.WaitGroup
	probes.stop = sync.OnceFunc(func() {
		close(done)
		running.Wait()
	})
	t.Cleanup(probes.stop)
	started := time.Now()
	for i := range probes.series {
		running.Go(func() {
			series := &probes.series[i]
			for seq := uint32(0); ; seq++ {
				attempt := series.run(ctx, client, seq)
				series.attempts = append(series.attempts, attempt)
				t.Logf("split_probe range=%s op=%s key=%x start=%s elapsed=%s result=%s",
					series.rangeName, series.operation, attempt.key, attempt.started.UTC().Format(time.RFC3339Nano),
					attempt.finished.Sub(attempt.started), attempt.outcome)
				if attempt.outcome == "ok" {
					select {
					case probes.progress <- splitProbeSuccess{i, attempt.started}:
					default:
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-done:
					return
				case <-time.After(splitProbePause):
				}
			}
		})
	}
	probes.awaitSuccess(t, ctx, started)
	return probes
}

func (s *splitProbeSeries) run(ctx context.Context, client kvv1connect.KVServiceClient, seq uint32) splitProbeAttempt {
	attempt := splitProbeAttempt{key: s.key, started: time.Now(), outcome: "ok"}
	call, cancel := context.WithTimeout(ctx, splitProbeDeadline)
	defer cancel()
	switch s.operation {
	case "get":
		response, err := client.Get(call, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: s.key}))
		if err != nil {
			attempt.outcome = connect.CodeOf(err).String()
		} else if record := response.Msg.GetRecord(); !bytes.Equal(record.GetKey(), s.key) ||
			!bytes.Equal(record.GetValue(), s.value) || !bytes.Equal(record.GetRevision(), s.revision) {
			attempt.outcome = "record_mismatch"
		}
	case "scan":
		response, err := client.Scan(call, connect.NewRequest(&kv.ScanRequest{Keyspace: "default", Limit: 1,
			Range: &kv.KeyRange{Start: s.key, End: append(bytes.Clone(s.key), 0)},
		}))
		if err != nil {
			attempt.outcome = connect.CodeOf(err).String()
		} else if rows := response.Msg.GetRecords(); len(rows) != 1 || !bytes.Equal(rows[0].GetKey(), s.key) ||
			!bytes.Equal(rows[0].GetValue(), s.value) || !bytes.Equal(rows[0].GetRevision(), s.revision) {
			attempt.outcome = "record_mismatch"
		}
	case "apply":
		attempt.key = binary.BigEndian.AppendUint32(bytes.Clone(s.key), seq)
		response, err := client.Apply(call, connect.NewRequest(&kv.ApplyRequest{Keyspace: "default",
			Checks:    []*kv.Check{{Key: attempt.key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
			Mutations: []*kv.Mutation{{Key: attempt.key, Operation: &kv.Mutation_PutValue{PutValue: s.value}}},
		}))
		if err != nil {
			attempt.outcome = connect.CodeOf(err).String()
		} else if attempt.revision = response.Msg.GetApplied().GetRevision(); len(attempt.revision) == 0 {
			attempt.outcome = "unexpected_apply_result"
		}
	}
	attempt.finished = time.Now()
	return attempt
}

func (p *largeSplitProbes) awaitSuccess(t *testing.T, ctx context.Context, since time.Time) {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	ok := make(map[int]bool)
	for len(ok) < len(p.series) {
		select {
		case sample := <-p.progress:
			if !sample.started.Before(since) {
				ok[sample.series] = true
			}
		case <-wait.Done():
			t.Fatalf("only %d of %d split probe streams succeeded after %s: %v", len(ok), len(p.series), since.UTC(), wait.Err())
		}
	}
}

func (p *largeSplitProbes) finish(t *testing.T, ctx context.Context, submitted, published time.Time) {
	t.Helper()
	p.awaitSuccess(t, ctx, published)
	p.stop()
	t.Logf("split_probe_window submitted=%s publication_observed=%s pause=%s deadline=%s",
		submitted.UTC().Format(time.RFC3339Nano), published.UTC().Format(time.RFC3339Nano), splitProbePause, splitProbeDeadline)
	for _, s := range p.series {
		var lastSuccess time.Time
		var gap time.Duration
		var attempts, failures, confirmed, presentAfterError, absentAfterError int
		for _, attempt := range s.attempts {
			if attempt.outcome == "record_mismatch" || attempt.outcome == "unexpected_apply_result" {
				t.Fatalf("split %s %s key %x: %s", s.rangeName, s.operation, attempt.key, attempt.outcome)
			}
			ok := attempt.outcome == "ok"
			if !attempt.finished.Before(submitted) && !attempt.started.After(published) {
				attempts++
				if !ok {
					failures++
				}
			}
			if ok {
				if !lastSuccess.IsZero() && !lastSuccess.After(published) && !attempt.finished.Before(submitted) {
					gap = max(gap, attempt.finished.Sub(lastSuccess))
				}
				lastSuccess = attempt.finished
			}
			if s.operation != "apply" {
				continue
			}
			call, cancel := context.WithTimeout(ctx, 3*time.Second)
			reply, err := p.client.Get(call, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: attempt.key}))
			cancel()
			if err != nil {
				t.Fatalf("read split probe receipt %x: %v", attempt.key, err)
			}
			record := reply.Msg.GetRecord()
			if record == nil {
				if ok {
					t.Fatalf("lost acknowledged split probe write %x", attempt.key)
				}
				absentAfterError++
				continue
			}
			if !bytes.Equal(record.GetKey(), attempt.key) || !bytes.Equal(record.GetValue(), s.value) ||
				len(record.GetRevision()) == 0 || (ok && !bytes.Equal(record.GetRevision(), attempt.revision)) {
				t.Fatalf("changed split probe receipt %x", attempt.key)
			}
			if ok {
				confirmed++
			} else {
				presentAfterError++
			}
		}
		t.Logf("split_probe_summary range=%s op=%s attempts_overlapping_split=%d failed_overlapping_split=%d max_success_gap=%s acknowledged_receipts=%d present_after_error=%d absent_after_error=%d",
			s.rangeName, s.operation, attempts, failures, gap, confirmed, presentAfterError, absentAfterError)
	}
}
