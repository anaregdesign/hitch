package node

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestBenchmarkLatencyHooksZeroWhenUnsetAndActiveWhenConfigured(t *testing.T) {
	ensureTestPKI(t)

	// 1. Default configuration must attach the raw mTLS *http.Transport directly (zero wrapper overhead).
	defaultCluster := openQualificationCluster(t, "off", true, "000000016d")
	for id := uint64(1); id <= 3; id++ {
		store := defaultCluster.stores[id]
		store.node.mu.RLock()
		for _, peer := range store.node.storePeers {
			if _, wrapped := peer.client.Transport.(*simulatedRTTTransport); wrapped {
				store.node.mu.RUnlock()
				t.Fatalf("default storePeer unexpectedly wrapped transport with simulatedRTTTransport")
			}
			if _, raw := peer.client.Transport.(*http.Transport); !raw {
				store.node.mu.RUnlock()
				t.Fatalf("default storePeer transport = %T, want *http.Transport", peer.client.Transport)
			}
		}
		store.node.mu.RUnlock()
	}

	// 2. Verify simulatedRTTTransport semantics: 1/2 RTT on SendMessages, full 1x RTT on request/response RPCs.
	baseCalls := 0
	mockBase := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		baseCalls++
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})
	rtt := 20 * time.Millisecond
	rt := &simulatedRTTTransport{base: mockBase, rtt: rtt}

	reqSend, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://store-2:8443/hitch.cluster.v1.RaftTransportService/SendMessages", nil)
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	if _, err := rt.RoundTrip(reqSend); err != nil {
		t.Fatal(err)
	}
	sendElapsed := time.Since(t0)
	if sendElapsed < 8*time.Millisecond {
		t.Fatalf("SendMessages simulated leg took %v, expected >= %v (rtt/2)", sendElapsed, rtt/2)
	}

	reqRPC, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://store-2:8443/hitch.cluster.v1.TransactionService/Prewrite", nil)
	if err != nil {
		t.Fatal(err)
	}
	t1 := time.Now()
	if _, err := rt.RoundTrip(reqRPC); err != nil {
		t.Fatal(err)
	}
	rpcElapsed := time.Since(t1)
	if rpcElapsed < 18*time.Millisecond {
		t.Fatalf("RPC simulated round-trip took %v, expected >= %v", rpcElapsed, rtt)
	}
	if baseCalls != 2 {
		t.Fatalf("baseCalls = %d, want 2", baseCalls)
	}

	// 3. Verify end-to-end 3-Store cluster configured via Config.BenchmarkNetworkRTT + Config.BenchmarkWALSyncDelay.
	syncDelay := 6 * time.Millisecond
	netRTT := 8 * time.Millisecond
	delayedCluster := newQualificationCluster(t, "off", true, "000000016d")
	for id := uint64(1); id <= 3; id++ {
		delayedCluster.stores[id].cfg.BenchmarkNetworkRTT = netRTT
		delayedCluster.stores[id].cfg.BenchmarkWALSyncDelay = syncDelay
		delayedCluster.start(id)
	}
	for id := uint64(1); id <= 3; id++ {
		store := delayedCluster.stores[id]
		store.node.mu.RLock()
		for _, peer := range store.node.storePeers {
			if _, wrapped := peer.client.Transport.(*simulatedRTTTransport); !wrapped {
				store.node.mu.RUnlock()
				t.Fatalf("configured storePeer transport = %T, want *simulatedRTTTransport", peer.client.Transport)
			}
		}
		store.node.mu.RUnlock()
	}

	_ = delayedCluster.leader(catalogGroupID)
	_ = delayedCluster.leader(2)
	_ = delayedCluster.leader(3)
	delayedCluster.wait("all Stores know Catalog leader", func() bool {
		for id := uint64(1); id <= 3; id++ {
			rep := delayedCluster.stores[id].node.localReplica(catalogGroupID)
			if rep == nil || rep.raft.Leader() == 0 {
				return false
			}
		}
		return true
	})

	target := delayedCluster.leader(2).node.localReplica(2).shardState.Target()
	writeStarted := time.Now()
	_ = delayedCluster.apply(2, delayedCluster.onePhase(target, []byte{0x10, 0x01}, []byte("latency-hook-value")))
	writeElapsed := time.Since(writeStarted)
	// A 1PC replicated write requires at least 1 StoreJournal sync + 1 Raft replication RTT + 1 MVCC apply sync.
	wantFloor := 2*syncDelay + netRTT - 2*time.Millisecond
	if writeElapsed < wantFloor {
		t.Fatalf("replicated write completed in %v, expected >= %v with syncDelay=%v netRTT=%v", writeElapsed, wantFloor, syncDelay, netRTT)
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
