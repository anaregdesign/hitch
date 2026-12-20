package identity

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
)

// Grant binds an incoming URI SAN to an outbound certificate. The same ID
// must appear on both certificates. Gateway IDs never identify transactions.
type Grant struct {
	Role      string   `json:"role"`
	ID        string   `json:"id"`
	Keyspaces []string `json:"keyspaces"`
	CertFile  string   `json:"cert_file"`
	KeyFile   string   `json:"key_file"`
}

func ParseGrants(raw string) ([]Grant, error) {
	var grants []Grant
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&grants); err != nil {
		return nil, fmt.Errorf("expected a JSON array of principal grants: %w", err)
	}
	if d.Decode(new(any)) != io.EOF {
		return nil, errors.New("unexpected trailing data")
	}
	return validateGrants(grants)
}

func validateGrants(grants []Grant) ([]Grant, error) {
	grants = slices.Clone(grants)
	slices.SortFunc(grants, func(a, b Grant) int {
		return cmp.Or(cmp.Compare(a.Role, b.Role), cmp.Compare(a.ID, b.ID))
	})
	hasClient := false
	for i, g := range grants {
		if !ValidName(g.ID) || (g.Role != "client" && g.Role != "operator") || len(g.Keyspaces) == 0 ||
			strings.TrimSpace(g.CertFile) == "" || strings.TrimSpace(g.KeyFile) == "" || strings.ContainsRune(g.KeyFile+g.CertFile, 0) {
			return nil, errors.New("each grant requires a client or operator role, ID, keyspaces and certificate and key paths")
		}
		if i > 0 && grants[i-1].Role == g.Role && grants[i-1].ID == g.ID {
			return nil, fmt.Errorf("duplicate grant for %s/%s", g.Role, g.ID)
		}
		seen := make(map[string]bool, len(g.Keyspaces))
		for _, name := range g.Keyspaces {
			if !sdk.ValidKeyspace(name) || seen[name] {
				return nil, fmt.Errorf("invalid or duplicate Keyspace for %s/%s", g.Role, g.ID)
			}
			seen[name] = true
		}
		hasClient = hasClient || g.Role == "client"
	}
	if !hasClient {
		return nil, errors.New("at least one client grant is required")
	}
	return grants, nil
}

type peer struct{ role, id string }

type principal struct {
	keyspaces  map[string]bool
	client     *sdk.Client
	admin      *sdk.MessagingAdmin
	signingKey []byte
}

type principalKey struct{}

// Authenticate pins one credential generation for the complete request.
// Request headers and the request body never participate in principal selection.
func (c *Credentials) Authenticate(ctx context.Context, state *tls.ConnectionState, expectedRole string, stream bool) (context.Context, func(), error) {
	role, id, err := peerIdentity(state)
	if err != nil || role != expectedRole {
		return nil, nil, denied()
	}
	set := c.acquire()
	if set == nil {
		return nil, nil, denied()
	}
	p := set.principals[peer{role, id}]
	expires := set.validUntil(state)
	if p == nil || expires.IsZero() {
		set.release()
		return nil, nil, denied()
	}
	ctx = context.WithValue(ctx, principalKey{}, p)
	if !stream {
		return ctx, set.release, nil
	}
	// Active subscriptions end with their certificate or TLS generation.
	// AfterFunc schedules work only on retirement, never for idle connections.
	deadline, stop := context.WithDeadline(ctx, expires)
	ctx, cancel := context.WithCancelCause(deadline)
	unregister := context.AfterFunc(set.streams, func() { cancel(sdk.ErrUnavailable) })
	return ctx, func() {
		unregister()
		cancel(nil)
		stop()
		set.release()
	}, nil
}

// TLS authenticates a connection only at handshake. Recheck the chain's
// lifetime and trust anchor on every new RPC over a pooled connection.
func (s *credentialSet) validUntil(state *tls.ConnectionState) time.Time {
	now := time.Now()
	for _, chain := range state.VerifiedChains {
		if len(chain) == 0 || !slices.ContainsFunc(s.anchors, func(anchor []byte) bool { return slices.Equal(anchor, chain[len(chain)-1].Raw) }) {
			continue
		}
		expires := chain[0].NotAfter
		for _, cert := range chain {
			if now.Before(cert.NotBefore) || !now.Before(cert.NotAfter) {
				expires = time.Time{}
				break
			}
			if cert.NotAfter.Before(expires) {
				expires = cert.NotAfter
			}
		}
		if !expires.IsZero() {
			return expires
		}
	}
	return time.Time{}
}

func denied() error {
	return connect.NewError(connect.CodePermissionDenied, errors.New("principal is not authorized for this operation"))
}

func SigningKey(ctx context.Context) []byte {
	p, _ := ctx.Value(principalKey{}).(*principal)
	if p == nil {
		return nil
	}
	return p.signingKey
}

// Client accepts the empty name for Ping. Keyspace operations must still
// bind the supplied name through sdk.Client.Keyspace, which rejects "".
func Client(ctx context.Context, name string) (*sdk.Client, error) {
	p, _ := ctx.Value(principalKey{}).(*principal)
	if p == nil || p.client == nil {
		return nil, denied()
	}
	if name != "" {
		if !sdk.ValidKeyspace(name) {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid Keyspace"))
		}
		if !p.keyspaces[name] {
			return nil, denied()
		}
	}
	return p.client, nil
}

func Admin(ctx context.Context, name string) (*sdk.MessagingAdmin, error) {
	p, _ := ctx.Value(principalKey{}).(*principal)
	if p == nil || p.admin == nil {
		return nil, denied()
	}
	if !sdk.ValidKeyspace(name) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid Keyspace"))
	}
	if !p.keyspaces[name] {
		return nil, denied()
	}
	return p.admin, nil
}
