package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/telemetry"
)

func TestValidKeyspaceAndPhysicalBoundaries(t *testing.T) {
	for _, valid := range []string{
		"0", "9", "A", "Z", "a", "z",
		"a-", "a.", "a/", "a_", "a0",
		"default", "secondary", "app", "app-2", "app/v2", "app.v2", "app_v2",
		strings.Repeat("k", MaxKeyspaceBytes),
	} {
		if !ValidKeyspace(valid) {
			t.Fatalf("ValidKeyspace(%q) = false, want true", valid)
		}
		pos := PhysicalPosition(valid, []byte{0, 0xff})
		ks, logical, ok := SplitPhysicalPosition(pos)
		if !ok || ks != valid || !bytes.Equal(logical, []byte{0, 0xff}) || !ValidPhysicalPosition(pos) {
			t.Fatalf("SplitPhysicalPosition(%q) = (%q, %x, %t)", valid, ks, logical, ok)
		}
		end := KeyspaceEnd(valid)
		if ValidPhysicalPosition(end) {
			t.Fatalf("KeyspaceEnd(%q) was accepted as a ShardRoute physical position", valid)
		}
		if err := validateRange(&cluster.PhysicalKeyRange{End: end}); !errors.Is(err, ErrInvalid) {
			t.Fatalf("validateRange accepted KeyspaceEnd(%q): %v", valid, err)
		}
	}

	for _, invalid := range []string{
		"", "-a", ".a", "_a", "/a",
		"a:b", "a,b", "a=b", "a b", "a\tb", "a\nb",
		"a\x00b", "a\x01b", "日本語",
		strings.Repeat("k", MaxKeyspaceBytes+1),
	} {
		if ValidKeyspace(invalid) {
			t.Fatalf("ValidKeyspace(%q) = true, want false", invalid)
		}
	}
}

func TestPrefixAdjacentKeyspacesBinaryKeysAndReadViewTokenIsolation(t *testing.T) {
	m := openTestMachine(t, filepath.Join(t.TempDir(), "prefix"))
	keyspaces := []string{"0", "A", "Z", "a", "a-", "a.", "a/", "a0", "ab", "abc", "app", "app-2", "app/v2", "app2"}
	logicalKeys := [][]byte{{0}, {0, 0}, {0, 0xff}, {'d'}, {'x', 0, 'y'}, {0xff}, {0xff, 0}}

	idx := uint64(1)
	ts := uint64(1)
	for _, ks := range keyspaces {
		for _, k := range logicalKeys {
			val := fmt.Appendf(nil, "%s|%x", ks, k)
			applyTestPut(t, m, idx, ks, k, val, ts)
			idx++
			ts += 2
		}
	}

	// Unbounded Scan using KeyspaceEnd(<ks>) = <ks>\x01 must return only records
	// in that exact Keyspace with zero leakage from prefix-adjacent Keyspaces.
	for _, ks := range keyspaces {
		req := &cluster.ScanRequest{
			Target:        m.Target(),
			Keyspace:      ks,
			PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition(ks, nil), End: KeyspaceEnd(ks)},
		}
		pin, err := m.PinCurrentRead(t.Context(), req)
		requireNoError(t, err)
		resp, err := pin.Scan(t.Context(), req)
		requireNoError(t, pin.Close())
		requireNoError(t, err)
		if len(resp.GetRecords()) != len(logicalKeys) {
			t.Fatalf("scan(%q) returned %d records, want %d", ks, len(resp.GetRecords()), len(logicalKeys))
		}
		for i, rec := range resp.GetRecords() {
			wantVal := fmt.Appendf(nil, "%s|%x", ks, logicalKeys[i])
			if !bytes.Equal(rec.GetKey(), logicalKeys[i]) || !bytes.Equal(rec.GetValue(), wantVal) {
				t.Fatalf("scan(%q)[%d] = (%x, %q), want (%x, %q)", ks, i, rec.GetKey(), rec.GetValue(), logicalKeys[i], wantVal)
			}
		}
	}

	// ReadView token v2 binds variable-length Keyspace without ("ab", ...) vs ("abc", ...) collision.
	abGet := getRequest(m, "ab", []byte{'d'})
	pinAB, err := m.PinCurrentRead(t.Context(), abGet)
	requireNoError(t, err)
	abResp, err := pinAB.Get(t.Context(), abGet)
	requireNoError(t, pinAB.Close())
	requireNoError(t, err)
	if len(abResp.GetResponse().GetReadView()) == 0 {
		t.Fatal("missing ReadView for Keyspace ab")
	}

	abcCross := &cluster.GetRequest{
		Target:  m.Target(),
		Request: &kv.GetRequest{Keyspace: "abc", Key: []byte{'d'}, ReadView: abResp.GetResponse().GetReadView()},
	}
	pinABC, err := m.PinCurrentRead(t.Context(), abcCross)
	requireNoError(t, err)
	_, crossErr := pinABC.Get(t.Context(), abcCross)
	requireNoError(t, pinABC.Close())
	if !errors.Is(crossErr, ErrReadView) {
		t.Fatalf("ReadView from Keyspace \"ab\" was accepted on Keyspace \"abc\": %v", crossErr)
	}

	// Splitting at bare Keyspace boundary "app\x00" cleanly separates < "app" from >= "app".
	source := m.Route()
	child := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 9, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: source.Target.ClusterIncarnation},
		Range:  &cluster.PhysicalKeyRange{Start: PhysicalPosition("app", nil)},
	}
	step := &cluster.TopologyStep{
		Id:         topologyID(m, cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_PARENT),
		Source:     source,
		Assignment: &cluster.TopologyStep_Child{Child: child},
	}
	proof, err := m.ProveSplit(t.Context(), step)
	requireNoError(t, err)
	applyTopologyTest(t, m, idx, proof.Command)
	seed, err := m.SplitSeed(t.Context(), child)
	requireNoError(t, err)

	childMachine, err := Open(filepath.Join(t.TempDir(), "child"), child.Target, child.Range, telemetry.TarpDatabase{})
	requireNoError(t, err)
	t.Cleanup(func() { requireNoError(t, childMachine.Close()) })
	requireNoError(t, childMachine.Restore(0, seed))

	for _, ks := range keyspaces {
		owner := m
		other := childMachine
		if ks >= "app" {
			owner, other = childMachine, m
		}
		if pin, err := other.PinCurrentRead(t.Context(), getRequest(other, ks, []byte{0})); pin != nil || !errors.Is(err, ErrWrongShard) {
			t.Fatalf("non-owner accepted %q after bare Keyspace split: %v, %v", ks, pin, err)
		}
		scanReq := &cluster.ScanRequest{
			Target:        owner.Target(),
			Keyspace:      ks,
			PhysicalRange: &cluster.PhysicalKeyRange{Start: PhysicalPosition(ks, nil), End: KeyspaceEnd(ks)},
		}
		pin, err := owner.PinCurrentRead(t.Context(), scanReq)
		requireNoError(t, err)
		page, err := pin.Scan(t.Context(), scanReq)
		requireNoError(t, pin.Close())
		requireNoError(t, err)
		if len(page.GetRecords()) != len(logicalKeys) {
			t.Fatalf("post-split owner scan(%q) = %d records, want %d", ks, len(page.GetRecords()), len(logicalKeys))
		}
	}
}
