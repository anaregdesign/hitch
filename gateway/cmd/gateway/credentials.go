package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/gateway/internal/identity"
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
)

type credentialAdmin struct {
	gatewayID   string
	credentials *identity.Credentials
}

func credentialAdminHandler(gatewayID string, credentials *identity.Credentials) (string, http.Handler) {
	path, handler := adminv1connect.NewCredentialAdminServiceHandler(&credentialAdmin{
		gatewayID: gatewayID, credentials: credentials,
	})
	errorWriter := connect.NewErrorWriter()
	return path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !credentials.IsOperator(r.TLS) {
			_ = errorWriter.Write(w, r, connect.NewError(connect.CodePermissionDenied,
				errors.New("credential rotation requires the Hitch operator role")))
			return
		}
		handler.ServeHTTP(w, r)
	})
}

func (a *credentialAdmin) RotateCredentials(_ context.Context, request *connect.Request[admin.RotateCredentialsRequest]) (*connect.Response[admin.RotateCredentialsResponse], error) {
	target := request.Msg.GetTarget()
	desired := request.Msg.GetDesiredGeneration()
	if len(desired) != sha256.Size || (target.GetStoreId() == 0 && target.GetGatewayId() == "") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("rotation requires a target and a 32-byte generation"))
	}
	if target.GetGatewayId() != a.gatewayID {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("rotation target does not match this Gateway"))
	}
	active, err := a.credentials.Rotate([sha256.Size]byte(desired))
	if err != nil {
		return nil, rotationFailure(err, active)
	}
	return connect.NewResponse(&admin.RotateCredentialsResponse{ActiveGeneration: active[:]}), nil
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
