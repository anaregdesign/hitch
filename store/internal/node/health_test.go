package node

import (
	"context"
	"testing"
)

func TestAcceptingRPCsTracksForegroundAdmission(t *testing.T) {
	fg, cancel := context.WithCancel(t.Context())
	defer cancel()
	n := Node{fgCtx: fg, ctx: t.Context()}
	if !n.AcceptingRPCs() {
		t.Fatal("foreground admission should be open without a Raft leader")
	}
	n.shuttingDown.Store(true)
	if n.AcceptingRPCs() {
		t.Fatal("admission remained open during leadership transfer")
	}
	n.shuttingDown.Store(false)
	cancel()
	if n.AcceptingRPCs() {
		t.Fatal("admission remained open after foreground cancellation")
	}
}
