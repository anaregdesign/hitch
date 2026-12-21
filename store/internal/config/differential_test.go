//go:build leandiff

package config

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func TestLeanStore(t *testing.T) {
	var cases struct {
		Selectors []struct {
			Input       string
			Name, Split bool
		}
		Watches []struct {
			Age, Now     int64
			Tail         uint64
			Narrow, Wake bool
		}
		Frames []struct {
			Family       uint32
			Value, Frame []byte
		}
	}
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Selectors) != 297 || len(cases.Watches) != 72 || len(cases.Frames) != 9 {
		t.Fatal("incomplete Store corpus")
	}
	for _, c := range cases.Selectors {
		_, err := ParseSplits(c.Input)
		if name := mvcc.ValidKeyspace(c.Input); name != c.Name || (err == nil) != c.Split {
			t.Fatalf("selector %q: Go name %t, splits error %v, Lean %t %t", c.Input, name, err, c.Name, c.Split)
		}
	}
	topic := &messaging.Topic{RetentionMillis: 1000, RetentionBytes: 1024}
	state := &cluster.TopicPartitionState{NowMillis: 100, Next: 9, History: []*cluster.TopicEvent{{Offset: 8, AcceptedUnixMillis: 90}}}
	for _, c := range cases.Watches {
		p := &cluster.SubscriptionPolicy{Protected: c.Age == 0, ReplayMillis: c.Age}
		if c.Narrow {
			p.ReplayBytes = 512
		}
		g := &cluster.GroupPosition{Group: "billing", Next: 8, Control: &cluster.GroupControl{Policy: p}}
		if got := topic.WatchReplay(state, g).NeedsCheck(c.Now, c.Tail); got != c.Wake {
			t.Fatalf("replay %+v: Go %t", c, got)
		}
	}
	for _, c := range cases.Frames {
		var buf bytes.Buffer
		mvcc.DigestBackupRecord(&buf, mvcc.MessageBackupAddress(c.Family, mvcc.PhysicalPosition("app", []byte("b"))), c.Value)
		if !bytes.Equal(buf.Bytes(), c.Frame) {
			t.Fatalf("family %d value %x: Go %x, Lean %x", c.Family, c.Value, buf.Bytes(), c.Frame)
		}
	}
}
