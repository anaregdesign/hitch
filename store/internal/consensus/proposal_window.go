package consensus

import (
	"context"
	"errors"

	"go.etcd.io/raft/v3"
)

// ProposalWindow admits proposals from a single caller and term. It does not
// pause peer traffic, read barriers, or application of already committed work.
type ProposalWindow struct {
	replica *Replica
	ctx     context.Context
	cancel  context.CancelFunc
	term    uint64
}

func (w *ProposalWindow) Context() context.Context { return w.ctx }
func (w *ProposalWindow) Term() uint64             { return w.term }

func (w *ProposalWindow) Propose(value []byte) ([]byte, error) {
	return w.replica.proposeCommand(w.ctx, w.term, w, value)
}

// WithProposalWindow rejects ordinary proposals until the callback returns,
// leadership changes, or the deadline expires. An applied Raft no-op (not a
// read barrier) drains even proposals admitted earlier with a lost reply.
func (g *Replica) WithProposalWindow(ctx context.Context, run func(*ProposalWindow) error) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("Raft proposal window requires a deadline")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	window := &ProposalWindow{replica: g, ctx: ctx, cancel: cancel}
	if err := g.call(ctx, func() error {
		status := g.raw.BasicStatus()
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}
		term := status.GetTerm()
		if g.activeProposalWindow(term) != nil {
			return ErrProposalWindow
		}
		window.term = term
		g.proposalWindow = window
		return nil
	}); err != nil {
		return err
	}
	if _, err := window.Propose(nil); err != nil {
		return err
	}
	return run(window)
}

// Called only on the RawNode thread.
func (g *Replica) activeProposalWindow(term uint64) *ProposalWindow {
	w := g.proposalWindow
	if w != nil && (w.ctx.Err() != nil || w.term != term) {
		w.cancel()
		g.proposalWindow = nil
		return nil
	}
	return w
}
