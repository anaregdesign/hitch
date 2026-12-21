# syntax=docker/dockerfile:1
ARG SDK_SOURCE=published
FROM golang:1.26.11-bookworm AS published
ENV CGO_ENABLED=0 GOWORK=off GOTOOLCHAIN=local

WORKDIR /src/gateway
COPY gateway/go.mod gateway/go.sum ./
RUN go mod download

# Compose tests the SDK on both sides of the RPC before publication.
# The release build keeps using the versions pinned in gateway/go.mod.
FROM published AS checkout
COPY sdk/ /src/sdk/
RUN GOWORK=auto go work init . ../sdk
ENV GOWORK=/src/gateway/go.work

FROM ${SDK_SOURCE} AS build
COPY gateway/cmd/ ./cmd/
COPY gateway/internal/ ./internal/
RUN go build -trimpath -ldflags="-s -w" -o /out/hitch-gateway ./cmd/gateway

FROM scratch
COPY --from=build /out/hitch-gateway /usr/local/bin/hitch-gateway
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/hitch-gateway"]
