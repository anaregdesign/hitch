# syntax=docker/dockerfile:1
FROM golang:1.26.11-bookworm AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOWORK=off GOTOOLCHAIN=local

COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN go build -trimpath -ldflags="-s -w" -o /out/hitch-gateway ./cmd/gateway

FROM scratch
COPY --from=build /out/hitch-gateway /usr/local/bin/hitch-gateway
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/hitch-gateway"]
