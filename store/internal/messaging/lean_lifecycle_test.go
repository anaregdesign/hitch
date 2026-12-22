//go:build leandiff

package messaging

import (
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

// Compare the deterministic decisions at the no-pending-work cut. Actual
// pending work, cross-shard receipt loss and replay use the live fixture.
func TestLeanLifecycle(t *testing.T) {
	raw, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	var cases struct {
		Routes []struct {
			Old, New uint32
			Pin      uint64
			Valid    bool
		}
		Rosters []struct{ Prior, Winner, Next, Epoch, Revision uint64 }
	}
	if err := json.Unmarshal(raw, &cases); err != nil || len(cases.Routes) != 36 || len(cases.Rosters) != 18 {
		t.Fatalf("vectors %v %d %d", err, len(cases.Routes), len(cases.Rosters))
	}
	for _, v := range cases.Routes {
		def := newControlFixture(t).topic
		def.Partitions = v.Old
		b, _ := json.Marshal([]*Topic{def})
		p, e := Parse(string(b))
		if e != nil {
			t.Fatal(e)
		}
		q := &cluster.ChangeTopicRequest{Keyspace: def.Keyspace, TopicId: def.ID, ExpectedRevision: v.Pin, OperationId: "change", Incarnation: make([]byte, 16), Delete: v.New == 0}
		if !q.Delete {
			def.Partitions = v.New
			q.Definition, _ = json.Marshal(def)
		}
		r, e := p.Registry().Begin(p, q)
		if (e == nil) != v.Valid {
			t.Fatalf("begin %+v: %v", v, e)
		}
		if e != nil {
			continue
		}
		old := &kv.Publication{TopicId: def.ID, RoutingRevision: 1}
		if p.Install(r) != nil || !errors.Is(p.Admit(def.Keyspace, old), ErrFenced) {
			t.Fatal("admission during freeze")
		}
		if p.Install(r.Finish(true)) != nil || p.Admit(def.Keyspace, old) == nil {
			t.Fatal("accepted stale revision")
		}
	}
	for _, v := range cases.Rosters {
		f := newControlFixture(t)
		assign := func(rev, id uint64) error {
			req := f.request(assignGroup)
			req.Assignment = &cluster.Assignment{Revision: rev}
			if id != 0 {
				req.Assignment.Principal = "bank"
				req.Assignment.Consumer = "worker" + strconv.FormatUint(id, 10)
			}
			_, e := f.topic.Control(f.s, req, "admin")
			return e
		}
		if e := assign(2, v.Prior); e != nil {
			t.Fatal(e)
		}
		e := assign(v.Revision, v.Winner)
		if (e == nil) != (v.Revision > 2) {
			t.Fatalf("assignment %+v: %v", v, e)
		}
		g := f.group()
		if g.Epoch != v.Epoch || g.Next != v.Next {
			t.Fatalf("state %+v: %v", v, g)
		}
	}
}
