package node

import (
	"errors"
	"testing"
	"time"
)

func TestConcurrentAdmissionsKeepTheVolumeReserve(t *testing.T) {
	var a writeAdmission
	now := time.Unix(1, 0)
	free := uint64(100)
	calls := 0
	measure := func(string) (uint64, error) {
		calls++
		if free == 0 {
			return 200, errors.New("failed probe")
		}
		return free, nil
	}
	admit := func(charge uint64) bool { return a.reserve(now, "", 30, charge, measure) }
	if !admit(40) || !admit(30) || admit(1) || calls != 1 {
		t.Fatal("incorrect initial credit")
	}
	a.finish(30)
	if admit(1) {
		t.Fatal("returned RPC can have consumed disk")
	}
	now = now.Add(100 * time.Millisecond)
	if admit(31) || !admit(30) {
		t.Fatal("lost the pending reservation across samples")
	}
	a.finish(40)
	a.finish(30)
	now = now.Add(time.Second)
	free = 0
	if admit(1) {
		t.Fatal("unknown disk space admitted work")
	}
	now = now.Add(time.Second)
	free = 29
	if admit(1) {
		t.Fatal("reserve underflow")
	}
	now = now.Add(time.Second)
	free = 100
	if !admit(70) {
		t.Fatal("no recovery after pressure")
	}
	a.finish(70)
	if a.inflight != 0 || a.diskRejected.Load() != 5 {
		t.Fatal("unexpected admission accounting")
	}
}
