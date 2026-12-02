# syntax=docker/dockerfile:1
FROM golang:1.26.11-bookworm AS build
ENV CGO_ENABLED=0 GOWORK=off GOTOOLCHAIN=local

WORKDIR /src/gateway
COPY gateway/go.mod gateway/go.sum ./
COPY sdk/go.mod sdk/go.sum ../sdk/
RUN go mod download
COPY gateway/cmd/ ./cmd/
COPY gateway/internal/ ./internal/
COPY sdk/ ../sdk/
RUN go build -trimpath -ldflags="-s -w" -o /out/hitch-gateway ./cmd/gateway

FROM scratch
COPY --from=build /out/hitch-gateway /usr/local/bin/hitch-gateway
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/hitch-gateway"]
