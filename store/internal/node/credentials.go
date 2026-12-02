package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

func (n *Node) RotateCredentials(ctx context.Context, request *connect.Request[admin.RotateCredentialsRequest]) (*connect.Response[admin.RotateCredentialsResponse], error) {
	if _, err := permit(ctx, identity.OperatorRole); err != nil {
		return nil, err
	}
	target := request.Msg.GetTarget()
	desired := request.Msg.GetDesiredGeneration()
	if len(desired) != sha256.Size || (target.GetStoreId() == 0 && target.GetGatewayId() == "") {
		return nil, rpcError(connect.CodeInvalidArgument, "rotation requires a target and a 32-byte generation")
	}
	if target.GetStoreId() != n.cfg.StoreID {
		return nil, rpcError(connect.CodeFailedPrecondition, "rotation target does not match this Store")
	}
	active, changed, err := n.credentials.Rotate([sha256.Size]byte(desired))
	if err != nil {
		return nil, rotationFailure(err, active)
	}
	if changed {
		n.drainPeerConnections()
	}
	return connect.NewResponse(&admin.RotateCredentialsResponse{ActiveGeneration: active[:]}), nil
}

func (n *Node) drainPeerConnections() {
	n.mu.RLock()
	transports := make([]*http.Transport, 0, len(n.storePeers))
	for _, peer := range n.storePeers {
		transports = append(transports, peer.transport)
	}
	n.mu.RUnlock()
	for _, transport := range transports {
		transport.CloseIdleConnections()
	}
}

func rotationFailure(cause error, active [sha256.Size]byte) error {
	code := connect.CodeFailedPrecondition
	reason := admin.CredentialRotationFailureReason_CREDENTIAL_ROTATION_FAILURE_REASON_INVALID_REPLACEMENT
	message := "invalid replacement credentials"
	switch {
	case errors.Is(cause, identity.ErrCredentialsUnavailable):
		code = connect.CodeUnavailable
		reason = admin.CredentialRotationFailureReason_CREDENTIAL_ROTATION_FAILURE_REASON_REPLACEMENT_UNAVAILABLE
		message = "replacement credential files are unavailable"
	case errors.Is(cause, identity.ErrGenerationMismatch):
		reason = admin.CredentialRotationFailureReason_CREDENTIAL_ROTATION_FAILURE_REASON_GENERATION_MISMATCH
		message = "staged credentials have a different generation"
	}
	failure := connect.NewError(code, errors.New(message))
	detail, err := connect.NewErrorDetail(&admin.CredentialRotationFailure{Reason: reason, ActiveGeneration: active[:]})
	if err == nil {
		failure.AddDetail(detail)
	}
	return failure
}
