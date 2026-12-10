package integration

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

func TestBootstrapLayoutMismatch(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_BOOTSTRAP_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_BOOTSTRAP_ENV to a fresh fixture with built images")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	override := filepath.Join(t.TempDir(), "different-split.yaml")
	if err := os.WriteFile(override, []byte(`services:
  store-3:
    environment:
      HITCH_STORE_SPLITS: "default:40"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	f := &fixture{t: t, env: env, setup: make(map[uint64]endpoint)}
	f.compose("-f", override, "up", "-d", "--no-build", "store-1", "store-2", "store-3", "gateway-1")
	for id := uint64(1); id <= 3; id++ {
		f.setup[id] = f.client(id, "coordinator", identity.Identity{Role: identity.CoordinatorRole, ID: coordinator})
	}
	key := []byte{0x60, 'b'}
	physical := txnPhysical(key)
	public := topologyGateway(t, env)
	awaitGateway(t, ctx, public, key)
	agreed := f.lookup(physical, 3)
	if !bytes.Equal(agreed.GetRange().GetEnd(), txnPhysical([]byte{0x80})) {
		t.Fatalf("matching voters published an unexpected route: %v", agreed)
	}
	if result := backupPut(t, ctx, public, "default", key, "agreed parent range", &kv.Check{
		Key: key, Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT},
	}); result.GetApplied() == nil {
		t.Fatalf("matching quorum did not acknowledge the conditional write: %v", result)
	}

	// The identity is authorized, but Store 3 initialized a different layout.
	peer := f.client(3, "store-2", identity.Store(2))
	for until := time.Now().Add(6 * time.Second); ; {
		result, err := peer.raft.SendMessages(ctx, connect.NewRequest(&cluster.SendMessagesRequest{
			SourceStoreId: 2, TargetStoreId: 3, ClusterIncarnation: agreed.Target.ClusterIncarnation,
		}))
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			break
		}
		if err == nil || time.Now().After(until) {
			t.Fatalf("divergent Store did not fence the agreed incarnation: %v, %v", result, err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	f.compose("stop", "store-2")
	minority, end := context.WithTimeout(ctx, 4*time.Second)
	if response, err := public.Get(minority, connect.NewRequest(&kv.GetRequest{Keyspace: "default", Key: key})); err == nil {
		t.Fatalf("divergent Store provided a quorum vote and served %v", response.Msg)
	}
	end()
	f.compose("start", "store-2")
	if value := string(awaitGateway(t, ctx, public, key).GetRecord().GetValue()); value != "agreed parent range" {
		t.Fatalf("matching restart returned %q", value)
	}

	f.compose("up", "-d", "--no-build", "--force-recreate", "store-3")
	if _, err := composeCommand(ctx, env, nil, "wait", "store-3"); err == nil {
		t.Fatal("Store reopened a data directory initialized with a different layout")
	}
	logs, err := composeCommand(ctx, env, nil, "logs", "store-3")
	if err != nil || !strings.Contains(strings.ToLower(logs), "bootstrap layout") {
		t.Fatalf("expected a bootstrap layout error on reopen: %v\n%s", err, logs)
	}
}
