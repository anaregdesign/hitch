package catalog

import (
	"bytes"
	"errors"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

func (c *Machine) ConfigureMessaging(p *messaging.Policy) { c.policy = p }

func (c *Machine) Topics() *messaging.Registry {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.topology.registry()
}
func (t *topology) registry() *messaging.Registry {
	if t != nil && t.topics != nil {
		return t.topics
	}
	return &messaging.Registry{}
}
func TopicCommand(q *cluster.InstallTopicRequest) ([]byte, error) {
	b, err := messaging.Encode(q)
	return append([]byte{topicCommand}, b...), err
}
func TopicOutcome(b []byte) error {
	if len(b) == 1 {
		switch b[0] {
		case 0:
			return nil
		case 1:
			return messaging.ErrInvalid
		case 2:
			return messaging.ErrFenced
		case 3:
			return messaging.ErrFull
		case 4:
			return ErrBusy
		}
	}
	return ErrInvalid
}
func (t *topology) applyTopic(p *messaging.Policy, raw []byte) (*topology, []byte, error) {
	v := new(cluster.InstallTopicRequest)
	if proto.Unmarshal(raw, v) != nil || v.Change == nil || t == nil {
		return t, []byte{1}, nil
	}
	r := t.registry()
	if !bytes.Equal(t.incarnation, v.Change.Incarnation) || r.Serial+1 != v.Revision {
		return t, []byte{2}, nil
	}
	next := *t
	switch v.Phase {
	case "fence":
		if t.backup != nil && len(t.backup.Pins) > 0 {
			return t, []byte{4}, nil
		}
		for _, op := range t.operations {
			if op.status.State == inProgress || op.step != nil && (op.outstanding() || op.retireOutstanding()) {
				return t, []byte{4}, nil
			}
		}
		staged, err := r.Begin(p, v.Change)
		switch {
		case errors.Is(err, messaging.ErrFull):
			return t, []byte{3}, nil
		case errors.Is(err, messaging.ErrFenced):
			return t, []byte{2}, nil
		case err != nil:
			return t, []byte{1}, nil
		}
		next.topics = staged
	case "activate", "cancel":
		if !proto.Equal(v.Change, r.Pending) || r.Decision != "" && r.Decision != v.Phase {
			return t, []byte{2}, nil
		}
		d := *r
		d.Decision = v.Phase
		next.topics = &d
	case "finish":
		if !proto.Equal(v.Change, r.Pending) || r.Decision == "" {
			return t, []byte{2}, nil
		}
		next.topics = r.Finish(r.Decision == "activate")
	default:
		return t, []byte{1}, nil
	}
	return &next, []byte{0}, nil
}
