package sdk

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/messaging/v1/messagingv1connect"
	"github.com/anaregdesign/hitch/sdk/internal/routing"
)

// TopicMetadata is an authorized read of one revision. Digest excludes
// unrelated Topics, the routing revision and the cluster incarnation.
type TopicMetadata struct {
	Keyspace        string              `json:"keyspace"`
	TopicID         string              `json:"id"`
	Partitions      uint32              `json:"partitions"`
	Revision        uint64              `json:"-"`
	Incarnation     []byte              `json:"-"`
	Digest          []byte              `json:"-"`
	Publishers      []string            `json:"publishers"`
	Groups          map[string][]string `json:"groups"`
	RetentionBytes  uint64              `json:"retention_bytes"`
	RetentionMillis int64               `json:"retention_millis"`
	RetainUntilAck  bool                `json:"retain_until_ack,omitempty"`
	ProtectedGroups []string            `json:"protected_groups,omitempty"`
	ChangeRange     *KeyRange           `json:"cdc,omitempty"`
}
type TopicChange struct {
	Definition  TopicMetadata
	OperationID string
	Delete      bool
}

const topicPage = 64 << 10

func getTopicPage(ctx context.Context, backend any, in *cluster.GetTopicRequest) (out *cluster.GetTopicResponse, err error) {
	switch b := backend.(type) {
	case *directBackend:
		err = b.router.CallTopicCatalog(ctx, func(c *routing.MessageClient) error {
			v, e := c.GetTopic(ctx, connect.NewRequest(in))
			if e == nil {
				out = v.Msg
			}
			return e
		})
	case *gatewayBackend:
		return unary(ctx, in, b.topics.GetTopic)
	case operatorGateway:
		return unary(ctx, in, b.topicAdmin.GetTopic)
	default:
		err = invalidRequest("Topic metadata requires a messaging client")
	}
	return
}
func sendTopicChange(ctx context.Context, backend any, in *cluster.ChangeTopicRequest) (out *cluster.ChangeTopicResponse, err error) {
	switch b := backend.(type) {
	case *directBackend:
		err = b.router.CallTopicCatalog(ctx, func(c *routing.MessageClient) error {
			v, e := c.ChangeTopic(ctx, connect.NewRequest(in))
			if e == nil {
				out = v.Msg
			}
			return e
		})
	case operatorGateway:
		return unary(ctx, in, b.topicAdmin.ChangeTopic)
	default:
		err = invalidRequest("Topic change requires an operator")
	}
	return
}

func readTopic(ctx context.Context, backend any, space, id string) (*TopicMetadata, error) {
	if !ValidKeyspace(space) || !ValidKeyspace(id) {
		return nil, invalidRequest("invalid Topic identity")
	}
	q := &cluster.GetTopicRequest{Keyspace: space, TopicId: id}
	var buf, digest []byte
	for {
		r, err := getTopicPage(ctx, backend, q)
		if err != nil {
			return nil, normalizeError(err)
		}
		if r.Revision == 0 || len(r.Incarnation) == 0 || len(r.Incarnation) > 64 ||
			q.Revision != 0 && (r.Revision != q.Revision || !bytes.Equal(q.Incarnation, r.Incarnation) || !bytes.Equal(digest, r.Digest)) {
			return nil, connect.NewError(connect.CodeAborted, errors.New("Topic revision changed"))
		}
		q.Revision, q.Incarnation, digest = r.Revision, r.Incarnation, r.Digest
		if r.Deleted {
			return &TopicMetadata{Keyspace: space, TopicID: id, Revision: q.Revision, Incarnation: q.Incarnation}, nil
		}
		if len(r.Definition) == 0 || len(r.Definition) > topicPage || len(buf)+len(r.Definition) > 1<<20 {
			return nil, invalidRequest("invalid Topic metadata length")
		}
		buf = append(buf, r.Definition...)
		if r.NextOffset == 0 {
			break
		}
		if int(r.NextOffset) != len(buf) {
			return nil, invalidRequest("invalid Topic metadata page")
		}
		q.Offset = r.NextOffset
	}
	var out TopicMetadata
	sum := sha256.Sum256(buf)
	if !bytes.Equal(sum[:], digest) || json.Unmarshal(buf, &out) != nil || out.TopicID != id || out.Keyspace != space || out.Partitions == 0 {
		return nil, invalidRequest("invalid Topic metadata")
	}
	out.Revision, out.Incarnation, out.Digest = q.Revision, q.Incarnation, digest
	return &out, nil
}
func (s *Keyspace) TopicMetadata(ctx context.Context, id string) (*TopicMetadata, error) {
	if s == nil || s.client == nil {
		return nil, invalidRequest("missing Keyspace")
	}
	ctx, cancel := context.WithTimeout(ctx, s.client.operationTimeout)
	defer cancel()
	return readTopic(ctx, s.client.backend, s.name, id)
}
func (a *MessagingAdmin) TopicMetadata(ctx context.Context, space, id string) (*TopicMetadata, error) {
	if a == nil || a.backend == nil {
		return nil, invalidRequest("missing operator")
	}
	ctx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	return readTopic(ctx, a.backend, space, id)
}
func (a *MessagingAdmin) ChangeTopic(ctx context.Context, c TopicChange) (*TopicMetadata, error) {
	d := c.Definition
	if a == nil || a.backend == nil || !ValidKeyspace(d.Keyspace) || !ValidKeyspace(d.TopicID) || !ValidKeyspace(c.OperationID) || len(d.Incarnation) == 0 || len(d.Incarnation) > 64 {
		return nil, invalidRequest("operator, Topic, incarnation and operation ID required")
	}
	raw, err := json.Marshal(d)
	if err != nil || len(raw) > 1<<20 {
		return nil, invalidRequest("invalid Topic definition")
	}
	if c.Delete {
		raw = nil
	}
	for off := 0; ; off += topicPage {
		end := min(off+topicPage, len(raw))
		q := &cluster.ChangeTopicRequest{Keyspace: d.Keyspace, TopicId: d.TopicID, Incarnation: d.Incarnation, ExpectedRevision: d.Revision, OperationId: c.OperationID, Definition: raw[off:end], Offset: uint32(off), More: end < len(raw), Delete: c.Delete}
		r, err := sendTopicChange(ctx, a.backend, q)
		if err != nil {
			return nil, normalizeError(err)
		}
		if r.Complete {
			if r.Revision == 0 || r.Revision != d.Revision+1 {
				return nil, invalidRequest("invalid Topic revision")
			}
			d.Revision = r.Revision
			digest := sha256.Sum256(raw)
			d.Digest = digest[:]
			if c.Delete {
				d.Partitions = 0
			}
			return &d, nil
		}
		if !q.More {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("Topic cutover pending, retry the identical request"))
		}
	}
}

func NewGatewayTopicMetadataHandler(authorize func(context.Context, string) (*Client, error), opts ...connect.HandlerOption) (string, http.Handler) {
	return messagingv1connect.NewTopicMetadataServiceHandler(messagingService{authorize}, opts...)
}
func NewGatewayTopicAdminHandler(authorize func(context.Context, string) (*MessagingAdmin, error), opts ...connect.HandlerOption) (string, http.Handler) {
	return adminv1connect.NewTopicAdminServiceHandler(messagingAdminService{authorize}, opts...)
}
func (s messagingService) GetTopic(ctx context.Context, q *connect.Request[cluster.GetTopicRequest]) (*connect.Response[cluster.GetTopicResponse], error) {
	c, err := s.authorize(ctx, q.Msg.Keyspace)
	if err != nil {
		return nil, err
	}
	v, err := getTopicPage(ctx, c.backend, q.Msg)
	if err != nil {
		return nil, normalizeError(err)
	}
	return connect.NewResponse(v), nil
}
func (s messagingAdminService) GetTopic(ctx context.Context, q *connect.Request[cluster.GetTopicRequest]) (*connect.Response[cluster.GetTopicResponse], error) {
	c, err := s.authorize(ctx, q.Msg.Keyspace)
	if err != nil {
		return nil, err
	}
	v, err := getTopicPage(ctx, c.backend, q.Msg)
	if err != nil {
		return nil, normalizeError(err)
	}
	return connect.NewResponse(v), nil
}
func (s messagingAdminService) ChangeTopic(ctx context.Context, q *connect.Request[cluster.ChangeTopicRequest]) (*connect.Response[cluster.ChangeTopicResponse], error) {
	c, err := s.authorize(ctx, q.Msg.Keyspace)
	if err != nil {
		return nil, err
	}
	v, err := sendTopicChange(ctx, c.backend, q.Msg)
	if err != nil {
		return nil, normalizeError(err)
	}
	return connect.NewResponse(v), nil
}
