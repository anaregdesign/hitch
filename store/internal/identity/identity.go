// Package identity validates Hitch service identities carried in TLS certificates.
package identity

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"strconv"
)

type Role string

const (
	StoreRole           Role = "store"
	GatewayRole         Role = "gateway"
	CoordinatorRole     Role = "coordinator"
	OperatorRole        Role = "operator"
	ClientRole          Role = "client"
	SplitControllerRole Role = "split-controller"
)

type Identity struct {
	Role Role
	ID   string
}

func Store(id uint64) Identity {
	return Identity{Role: StoreRole, ID: strconv.FormatUint(id, 10)}
}

func SplitController(id uint64) Identity {
	return Identity{Role: SplitControllerRole, ID: strconv.FormatUint(id, 10)}
}

func (i Identity) StoreID() (uint64, bool) {
	if i.Role != StoreRole {
		return 0, false
	}
	return numericID(i.ID)
}

func (i Identity) SplitControllerStoreID() (uint64, bool) {
	if i.Role != SplitControllerRole {
		return 0, false
	}
	return numericID(i.ID)
}

func numericID(text string) (uint64, bool) {
	id, err := strconv.ParseUint(text, 10, 64)
	return id, err == nil && id != 0 && text == strconv.FormatUint(id, 10)
}

func (i Identity) String() string {
	return "hitch://" + string(i.Role) + "/" + i.ID
}

func Peer(state *tls.ConnectionState) (Identity, error) {
	if state == nil || len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return Identity{}, errors.New("Hitch peer requires a verified TLS certificate")
	}
	return certificateIdentity(state.VerifiedChains[0][0])
}

func certificateIdentity(cert *x509.Certificate) (Identity, error) {
	if cert == nil || cert.IsCA {
		return Identity{}, errors.New("Hitch identity requires a leaf certificate")
	}
	var found Identity
	for _, uri := range cert.URIs {
		if uri.Scheme != "hitch" {
			continue
		}
		if found.Role != "" {
			return Identity{}, errors.New("certificate has multiple Hitch identity SANs")
		}
		if len(uri.Path) < 2 || uri.Path[0] != '/' {
			return Identity{}, errors.New("certificate has an invalid Hitch identity SAN")
		}
		candidate := Identity{Role: Role(uri.Host), ID: uri.Path[1:]}
		if !candidate.Valid() || uri.String() != candidate.String() {
			return Identity{}, fmt.Errorf("certificate has an invalid Hitch %q identity", candidate.Role)
		}
		found = candidate
	}
	if found.Role == "" {
		return Identity{}, errors.New("certificate has no Hitch identity URI SAN")
	}
	return found, nil
}

// Valid reports whether a role and name form a canonical Hitch identity.
func (i Identity) Valid() bool {
	switch i.Role {
	case StoreRole:
		_, ok := i.StoreID()
		return ok
	case SplitControllerRole:
		_, ok := i.SplitControllerStoreID()
		return ok
	case GatewayRole, CoordinatorRole, OperatorRole, ClientRole:
		return validName(i.ID)
	default:
		return false
	}
}

func validName(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for j, char := range []byte(id) {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
		case j > 0 && (char == '-' || char == '_' || char == '.'):
		default:
			return false
		}
	}
	return true
}
