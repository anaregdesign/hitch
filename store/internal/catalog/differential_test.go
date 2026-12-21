//go:build leandiff

package catalog

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

func TestLeanCatalog(t *testing.T) {
	var cases struct {
		Pins []struct {
			Initial uint64
			Steps   []struct {
				ID             string
				Now, TTL, High uint64
				Cut, Expiry    *uint64
			}
		}
		Placements []struct {
			Stores []uint64
			OK     bool
		}
	}
	data, err := os.ReadFile(os.Getenv("HITCH_LEAN_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Pins) != 3 || len(cases.Placements) != 24 {
		t.Fatal("incomplete Catalog corpus")
	}
	for _, trace := range cases.Pins {
		f := openTestCatalog(t)
		if err := f.machine.BootstrapTimestamp(trace.Initial); err != nil {
			t.Fatal(err)
		}
		if len(trace.Steps) != 5 {
			t.Fatal("incomplete pin history")
		}
		for i, c := range trace.Steps {
			cmd, err := BeginOnlineBackupCommand(&cluster.BeginOnlineBackupRequest{ClusterIncarnation: testIncarnation, BackupId: []byte(c.ID), TtlMs: c.TTL}, c.Now)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := DecodeBeginOnlineBackup(f.apply(cmd))
			pin := resp.GetPin()
			if c.Cut == nil {
				if !errors.Is(err, ErrExhausted) || pin != nil {
					t.Fatalf("high %d step %d: want exhausted, got %v %v", trace.Initial, i, pin, err)
				}
			} else if err != nil || pin.GetBackupTs() != *c.Cut || c.Expiry == nil || pin.GetExpiresUnixMs() != *c.Expiry {
				t.Fatalf("high %d step %d: Go %v %v, Lean cut %d", trace.Initial, i, pin, err, *c.Cut)
			}
			if high := f.machine.TimestampHighWater(); high != c.High {
				t.Fatalf("high %d step %d: Go high %d Lean %d", trace.Initial, i, high, c.High)
			}
		}
	}
	for _, c := range cases.Placements {
		if got := sameVoterStores(voterRoute(1, 2, 3), voterRoute(c.Stores...)); got != c.OK {
			t.Fatalf("placement %+v: Go %t", c, got)
		}
	}
}
