package node

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
)

func ensureTestPKI(t *testing.T) {
	t.Helper()
	if os.Getenv("HITCH_NATIVE_PKI_DIR") != "" {
		return
	}
	pkiDir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Hitch unit test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	if err := os.WriteFile(filepath.Join(pkiDir, "ca.pem"), caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	for index, inst := range []struct {
		dir  string
		role string
		id   string
	}{
		{dir: "store-1", role: "store", id: "1"},
		{dir: "store-2", role: "store", id: "2"},
		{dir: "store-3", role: "store", id: "3"},
		{dir: "store-4", role: "store", id: "4"},
		{dir: "store-5", role: "store", id: "5"},
		{dir: "store-6", role: "store", id: "6"},
		{dir: "coordinator", role: "coordinator", id: "test-coordinator"},
		{dir: "operator", role: "operator", id: "test-operator"},
		{dir: "split-controller-1", role: "split-controller", id: "1"},
	} {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(int64(index + 2)),
			Subject:      pkix.Name{CommonName: inst.dir},
			NotBefore:    ca.NotBefore,
			NotAfter:     ca.NotAfter,
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			URIs:         []*url.URL{{Scheme: "hitch", Host: inst.role, Path: "/" + inst.id}},
		}
		if inst.role == "store" {
			leaf.ExtKeyUsage = append(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
			leaf.DNSNames = []string{inst.dir, "localhost"}
			leaf.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}
		}
		der, err := x509.CreateCertificate(rand.Reader, leaf, issuer, key.Public(), caKey)
		if err != nil {
			t.Fatal(err)
		}
		priv, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		dest := filepath.Join(pkiDir, inst.dir)
		if err := os.Mkdir(dest, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dest, "cert.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dest, "key.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: priv}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HITCH_NATIVE_PKI_DIR", pkiDir)
}

func TestTimestampWindowSingleflightRefillAndPhaseCut(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", true, "")
	for _, p := range f.stores[1:4] {
		p.cfg.CatalogTimestampWindow = 16
		f.start(p.ID)
	}
	catLeader := f.leader(catalogGroupID)
	shardLeader := f.leader(2)
	placement := clusterv1connect.NewPlacementServiceClient(f.client(catLeader, f.writer), catLeader.origin)

	type span struct {
		first uint64
		last  uint64
	}
	const callers = 24
	beforeApplied := catLeader.node.localReplica(catalogGroupID).raft.Applied()
	spans := make([]span, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Go(func() {
			count := uint32(1)
			if i%3 == 0 {
				count = 2
			}
			resp, err := placement.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{Count: count}))
			if err != nil {
				t.Errorf("caller %d allocate: %v", i, err)
				return
			}
			if resp.Msg.FirstTimestamp == 0 || resp.Msg.LastTimestamp != resp.Msg.FirstTimestamp+uint64(count)-1 {
				t.Errorf("caller %d invalid span: %+v", i, resp.Msg)
				return
			}
			spans[i] = span{first: resp.Msg.FirstTimestamp, last: resp.Msg.LastTimestamp}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	slices.SortFunc(spans, func(a, b span) int {
		if a.first < b.first {
			return -1
		}
		if a.first > b.first {
			return 1
		}
		return 0
	})
	for i := 1; i < len(spans); i++ {
		if spans[i].first <= spans[i-1].last {
			t.Fatalf("overlapping timestamp spans %+v and %+v", spans[i-1], spans[i])
		}
	}
	// 24 callers (total 32 timestamps across window=16) must reserve only ~2-3 windows, never 24 Raft commits.
	if delta := catLeader.node.localReplica(catalogGroupID).raft.Applied() - beforeApplied; delta > 6 {
		t.Fatalf("expected coalesced window reservations, got %d catalog Raft commits for %d callers", delta, callers)
	}

	// Verify min_after_ts jumps strictly past the floor.
	floored, err := placement.AllocateTimestamp(f.ctx, connect.NewRequest(&cluster.AllocateTimestampRequest{
		Count: 3, MinAfterTs: 500,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if floored.Msg.FirstTimestamp <= 500 || floored.Msg.LastTimestamp != floored.Msg.FirstTimestamp+2 {
		t.Fatalf("min_after_ts=500 returned %+v", floored.Msg)
	}

	// Certifying a PhaseFloor while an active window still has unissued capacity must NOT seal
	// unissued timestamps in the current window.
	r := shardLeader.node.localReplica(2)
	if err := shardLeader.node.operations.pruneTerminal(f.ctx, r, r.shardState.Target(), new(terminalSweep), func() string { return "" }); err != nil {
		t.Fatal(err)
	}
	startResp, err := placement.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	if err != nil {
		t.Fatal(err)
	}
	pk := []byte("window-2pc-after-phase-cut")
	txnClient := clusterv1connect.NewTransactionServiceClient(f.client(shardLeader, f.writer), shardLeader.origin)
	prewriteResp, err := txnClient.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
		Target: r.shardState.Target(),
		Transaction: &cluster.TxnRef{
			Keyspace: "default", StartTs: startResp.Msg.FirstTimestamp, PrimaryKey: pk,
			ClusterIncarnation: r.shardState.Target().ClusterIncarnation, CoordinatorId: "test-coordinator",
		},
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{pk}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: pk, Operation: &kv.Mutation_PutValue{PutValue: []byte("ok")}}}},
	}))
	if err != nil || prewriteResp.Msg.GetPrepared() == nil {
		t.Fatalf("2PC prewrite using fresh StartTs from active window failed after phase cut: %v, %v", prewriteResp, err)
	}

	// Catalog leader transfer must start strictly above durable timestampHighWater.
	oldHighWater := catLeader.node.catalog.TimestampHighWater()
	nextStore := catLeader.ID%3 + 1
	if err := catLeader.node.localReplica(catalogGroupID).raft.TransferLeader(f.ctx, nextStore); err != nil {
		t.Fatal(err)
	}
	f.wait("transferred catalog leader", func() bool {
		return f.stores[nextStore].node.localReplica(catalogGroupID).raft.IsLeader()
	})
	newPlacement := clusterv1connect.NewPlacementServiceClient(f.client(f.stores[nextStore], f.writer), f.stores[nextStore].origin)
	afterTransfer, err := newPlacement.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	if err != nil {
		t.Fatal(err)
	}
	if afterTransfer.Msg.FirstTimestamp <= oldHighWater {
		t.Fatalf("new catalog leader allocated %d <= old durable high-water %d", afterTransfer.Msg.FirstTimestamp, oldHighWater)
	}
}

func TestOnePhaseBatcherOrderingReceiptsAndIntentIsolation(t *testing.T) {
	ensureTestPKI(t)
	f := newQualificationCluster(t, "off", true, "")
	for _, p := range f.stores[1:4] {
		p.cfg.CatalogTimestampWindow = 64
		p.cfg.CheckBeforePropose = false
		f.start(p.ID)
	}
	catLeader := f.leader(catalogGroupID)
	shardLeader := f.leader(2)
	// Ensure Data Shard 2 leads on a different Store than Catalog so 1PC exercises peer TSO RPCs.
	if shardLeader.ID == catLeader.ID {
		nextStore := shardLeader.ID%3 + 1
		if err := shardLeader.node.localReplica(2).raft.TransferLeader(f.ctx, nextStore); err != nil {
			t.Fatal(err)
		}
		f.wait("data shard leader moved off catalog leader", func() bool {
			return f.stores[nextStore].node.localReplica(2).raft.IsLeader()
		})
		shardLeader = f.stores[nextStore]
	}

	target := shardLeader.node.localReplica(2).shardState.Target()
	placement := clusterv1connect.NewPlacementServiceClient(f.client(catLeader, f.writer), catLeader.origin)
	txnClient := clusterv1connect.NewTransactionServiceClient(f.client(shardLeader, f.writer), shardLeader.origin)
	kvClient := clusterv1connect.NewStoreKVServiceClient(f.client(shardLeader, f.writer), shardLeader.origin)

	// Install an uncommitted 2PC intent on "locked-key" to verify batch conflict isolation.
	startTs, err := placement.AllocateTimestamp(f.ctx, connect.NewRequest(new(cluster.AllocateTimestampRequest)))
	if err != nil {
		t.Fatal(err)
	}
	lockedKey := []byte("locked-key")
	prewrite, err := txnClient.Prewrite(f.ctx, connect.NewRequest(&cluster.PrewriteRequest{
		Target: target,
		Transaction: &cluster.TxnRef{
			Keyspace: "default", StartTs: startTs.Msg.FirstTimestamp, PrimaryKey: lockedKey,
			ClusterIncarnation: target.ClusterIncarnation, CoordinatorId: "test-coordinator",
		},
		Primary:  &cluster.PrimaryPrewrite{ParticipantKeys: [][]byte{lockedKey}},
		WriteSet: &cluster.TxnWriteSet{Mutations: []*kv.Mutation{{Key: lockedKey, Operation: &kv.Mutation_PutValue{PutValue: []byte("intent")}}}},
	}))
	if err != nil || prewrite.Msg.GetPrepared() == nil {
		t.Fatalf("seed 2PC intent: %v, %v", prewrite, err)
	}

	const writers = 20
	revisions := make([][]byte, writers)
	requests := make([]*cluster.ApplyRequest, writers)
	var wg sync.WaitGroup
	var conflictErr error
	var failedCheckReq *cluster.ApplyRequest
	var failedCheckResp *cluster.ApplyResponse

	wg.Go(func() {
		req := f.onePhase(target, lockedKey, []byte("contend"))
		_, conflictErr = kvClient.Apply(f.ctx, connect.NewRequest(req))
	})
	wg.Go(func() {
		req := f.onePhase(target, []byte("check-fail-key"), []byte("nope"))
		req.Request.Checks = []*kv.Check{{
			Key:       []byte("check-fail-key"),
			Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_PRESENT},
		}}
		failedCheckReq = req
		resp, applyErr := kvClient.Apply(f.ctx, connect.NewRequest(req))
		if applyErr != nil {
			t.Errorf("condition-failed apply returned RPC error: %v", applyErr)
			return
		}
		failedCheckResp = resp.Msg
	})
	for i := range writers {
		wg.Go(func() {
			key := []byte(fmt.Sprintf("batch-key-%02d", i))
			req := f.onePhase(target, key, []byte(fmt.Sprintf("val-%02d", i)))
			if i == writers-1 {
				req.MinAfterTs = 10_000
			}
			requests[i] = req
			resp, applyErr := kvClient.Apply(f.ctx, connect.NewRequest(req))
			if applyErr != nil {
				t.Errorf("writer %d apply failed: %v", i, applyErr)
				return
			}
			revisions[i] = resp.Msg.GetResponse().GetApplied().GetRevision()
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	if connect.CodeOf(conflictErr) != connect.CodeAborted {
		t.Fatalf("expected CodeAborted on 2PC intent conflict, got %v", conflictErr)
	}
	if failedCheckResp.GetResponse().GetConditionFailed() == nil {
		t.Fatalf("expected ConditionFailed outcome, got %+v", failedCheckResp)
	}
	// Replay of ConditionFailed attempt_id must return the exact ConditionFailed receipt.
	replayFailed, err := kvClient.Apply(f.ctx, connect.NewRequest(failedCheckReq))
	if err != nil || !proto.Equal(replayFailed.Msg, failedCheckResp) {
		t.Fatalf("condition-failed receipt replay mismatch: %v, %v", replayFailed, err)
	}

	for i, rev := range revisions {
		if len(rev) != 24 {
			t.Fatalf("writer %d invalid revision %x", i, rev)
		}
		ts := binary.BigEndian.Uint64(rev[16:])
		if i == writers-1 && ts <= 10_000 {
			t.Fatalf("writer %d with min_after_ts=10000 committed at %d", i, ts)
		}
	}

	// Exact receipt replay and GetPrimaryStatus recovery on a committed 1PC write.
	replayApplied, err := kvClient.Apply(f.ctx, connect.NewRequest(requests[0]))
	if err != nil || !bytes.Equal(replayApplied.Msg.GetResponse().GetApplied().GetRevision(), revisions[0]) {
		t.Fatalf("committed 1PC replay changed revision: got %v (%v), want %x", replayApplied, err, revisions[0])
	}
	status, err := txnClient.GetPrimaryStatus(f.ctx, connect.NewRequest(&cluster.GetPrimaryStatusRequest{
		Target:      target,
		Transaction: requests[0].Transaction,
	}))
	if err != nil || status.Msg.GetStatus().GetCommitted() == nil ||
		!bytes.Equal(status.Msg.GetStatus().GetOnePhaseResult().GetApplied().GetRevision(), revisions[0]) {
		t.Fatalf("GetPrimaryStatus did not return committed 1PC receipt: %v, %v", status, err)
	}
}
