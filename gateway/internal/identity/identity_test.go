package identity

import (
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"testing"
)

func TestAuthorizeOnlyVerifiedPublicClientIdentity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ids      []string
		verified bool
		want     bool
	}{
		{name: "client", ids: []string{"hitch://client/test-client"}, verified: true, want: true},
		{name: "gateway", ids: []string{"hitch://gateway/gateway-1"}, verified: true},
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
		})
	}
}
