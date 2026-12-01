package identity

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"net/url"
	"testing"
)

func TestAuthorizeOnlyVerifiedPublicClientIdentity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ids      []string
		verified bool
		want     bool
		operator bool
	}{
		{name: "client", ids: []string{"hitch://client/test-client"}, verified: true, want: true},
		{name: "gateway", ids: []string{"hitch://gateway/gateway-1"}, verified: true},
		{name: "operator", ids: []string{"hitch://operator/admin"}, verified: true, operator: true},
		{name: "unverified", ids: []string{"hitch://client/test-client"}},
		{name: "ambiguous", ids: []string{"hitch://client/test-client", "hitch://store/1"}, verified: true},
		{name: "noncanonical", ids: []string{"hitch://client/%74est-client"}, verified: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cert := &x509.Certificate{}
			for _, raw := range tc.ids {
				uri, err := url.Parse(raw)
				if err != nil {
					t.Fatal(err)
				}
				cert.URIs = append(cert.URIs, uri)
			}
			state := &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
			if tc.verified {
				state.VerifiedChains = [][]*x509.Certificate{{cert}}
			}
			if got := IsClient(state); got != tc.want {
				t.Fatalf("IsClient = %v, want %v", got, tc.want)
			}
			if got := IsOperator(state); got != tc.operator {
				t.Fatalf("IsOperator = %v, want %v", got, tc.operator)
			}
		})
	}
}

func TestGenerationMatchesPublicFraming(t *testing.T) {
	generation := credentialGeneration([][]byte{{0, 1}, {2}}, [][]byte{{3}, {4, 5}})
	const want = "c7e3e1e10b5d89fb11cfed790fe7a9c98221659a379a6d76250592d6b0e36261"
	if got := hex.EncodeToString(generation[:]); got != want {
		t.Fatalf("credential generation = %s, want %s", got, want)
	}
}
