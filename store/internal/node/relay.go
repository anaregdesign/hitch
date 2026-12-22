package node

import (
	"bytes"
	"context"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

const (
	relaySlots = 8
	// Overlap a new transfer with the preceding reply or retirement.
	// Further offers compete with delivery and ACK on the same writer.
	relayPerDestination = 2
)

type relayJob struct {
	addresses []string
	keys      [][]byte
	dst       partitionKey
	err       error
}

type relayPool struct {
	keys    map[string]bool
	busy    map[partitionKey]int
	running int
	done    chan relayJob
}

func (p *relayPool) finish(job relayJob) {
	for _, address := range job.addresses {
		delete(p.keys, address)
	}
	p.busy[job.dst]--
	if p.busy[job.dst] == 0 {
		delete(p.busy, job.dst)
	}
	p.running--
}

// Group only work already present in this scan page. A cursor following
// the first key rotates priority even if the offer fits only one prefix.
func (p *relayPool) dispatch(n *Node, r *raftReplica, target *cluster.ShardTarget, heads []mvcc.PendingHead) []byte {
	var next []byte
	var jobs []*relayJob
	groups := make(map[partitionKey]*relayJob)
	for _, head := range heads {
		address := string(head.Address)
		if p.keys[address] {
			continue
		}
		ks, key, ok := mvcc.SplitPhysicalPosition(head.Address)
		t := r.shardState.Messaging().Topic(ks, head.TopicID)
		if !ok || t == nil {
			n.relayFailures.Add(1)
			continue
		}
		dst := partitionKey{t, t.Route(key).Partition}
		job := groups[dst]
		if job == nil {
			if p.running == relaySlots || p.busy[dst] >= relayPerDestination {
				continue
			}
			job = &relayJob{dst: dst}
			jobs = append(jobs, job)
			groups[dst] = job
			p.running++
			p.busy[dst]++
			if next == nil {
				next = head.Address
			}
		}
		if len(job.keys) == messaging.MaxTransferKeys {
			continue
		}
		p.keys[address] = true
		job.keys = append(job.keys, key)
		job.addresses = append(job.addresses, address)
	}
	for _, j := range jobs {
		job := *j
		go func() {
			ctx, cancel := context.WithTimeout(n.ctx, transactionRPCBudget)
			defer cancel()
			topic := job.dst.topic.Route(job.keys[0])
			job.err = n.relayHead(ctx, r, target, job.keys, topic)
			p.done <- job
		}()
	}
	return next
}

func earlierAdmission(a, b uint64) uint64 {
	if a == 0 || b != 0 && b < a {
		return b
	}
	return a
}

// Visit each pending key at most once per pass, starting just after the
// previous dispatch. Busy destinations do not block the search for other
// work. Remember only one cursor per shard, never a queue of payloads.
func (p *relayPool) scan(n *Node, r *raftReplica, target *cluster.ShardTarget, cursor []byte) (next []byte, oldest uint64, err error) {
	next = cursor
	advanced := false
	after, wrapped := cursor, false
	for n.ctx.Err() == nil {
		heads, err := r.shardState.PendingHeads(n.ctx, target, after)
		if err != nil {
			return nil, oldest, err
		}
		if len(heads) == 0 {
			if len(cursor) == 0 || wrapped {
				break
			}
			after, wrapped = nil, true
			continue
		}
		stop := false
		for i, head := range heads {
			if wrapped && bytes.Compare(head.Address, cursor) > 0 {
				heads = heads[:i]
				stop = true
				break
			}
			after = head.Address
			oldest = earlierAdmission(oldest, head.SourceUnixMillis)
		}
		// A later page or wrap must never reset the first dispatch. Two
		// full offers can otherwise starve the replay that frees capacity.
		if dispatched := p.dispatch(n, r, target, heads); !advanced && dispatched != nil {
			next, advanced = dispatched, true
		}
		if p.running == relaySlots || stop {
			return next, oldest, nil
		}
	}
	return next, oldest, n.ctx.Err()
}

func (n *Node) runRelay() {
	p := relayPool{keys: make(map[string]bool), busy: make(map[partitionKey]int), done: make(chan relayJob, relaySlots)}
	defer func() {
		for p.running > 0 {
			p.finish(<-p.done)
		}
	}()
	type progress struct {
		cursor []byte
		oldest uint64
	}
	cursors := make(map[uint64]progress)
	first := 0
	failed := false
	for n.ctx.Err() == nil {
		n.messages.scans.Add(1)
		replicas := n.localReplicas()
		next := make(map[uint64]progress)
		var oldest uint64
		for i := range replicas {
			r := replicas[(first+i)%len(replicas)]
			if r.shardState == nil || !r.raft.IsLeader() {
				continue
			}
			target := r.shardState.Target()
			state := cursors[target.ShardId]
			if p.running < relaySlots {
				cursor, age, err := p.scan(n, r, target, state.cursor)
				if err != nil {
					n.relayFailures.Add(1)
					failed = true
				}
				state = progress{cursor, age}
			}
			next[target.ShardId] = state
			oldest = earlierAdmission(oldest, state.oldest)
		}
		first++
		n.relayOldest.Store(oldest)
		cursors = next

		// Consume a completion as soon as it arrives, without waiting for
		// the slowest peer. A source wake can interrupt either retry timer.
		for {
			delay := 5 * time.Second
			if failed {
				delay = 100 * time.Millisecond
			}
			select {
			case <-n.ctx.Done():
				return
			case job := <-p.done:
				p.finish(job)
				if job.err != nil {
					n.relayFailures.Add(1)
					failed = true
					continue
				}
			case <-n.messages.relay:
			case <-time.After(delay):
				failed = false
			}
			break
		}
	}
}
