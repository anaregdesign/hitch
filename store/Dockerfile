# syntax=docker/dockerfile:1
FROM golang:1.26.11-bookworm AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOWORK=off GOTOOLCHAIN=local

COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN go build -trimpath -ldflags="-s -w" -o /out/hitch-store ./cmd/store \
    && go build -trimpath -ldflags="-s -w" -o /out/hitch-cluster-backup ./cmd/cluster-backup \
    && go build -trimpath -ldflags="-s -w" -o /out/hitch-migrate-backup ./cmd/migrate-backup \
    && go build -trimpath -ldflags="-s -w" -o /out/hitch-verify-restore ./cmd/verify-restore \
    && mkdir -p /runtime/var/lib/hitch

FROM scratch
COPY --from=build /out/hitch-store /usr/local/bin/hitch-store
COPY --from=build /out/hitch-cluster-backup /usr/local/bin/hitch-cluster-backup
COPY --from=build /out/hitch-migrate-backup /usr/local/bin/hitch-migrate-backup
COPY --from=build /out/hitch-verify-restore /usr/local/bin/hitch-verify-restore
COPY --from=build --chown=65532:65532 /runtime/var/lib/ /var/lib/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/hitch-store"]
