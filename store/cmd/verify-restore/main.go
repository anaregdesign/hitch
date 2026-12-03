package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/config"
	"github.com/anaregdesign/hitch/store/internal/identity"
	"github.com/anaregdesign/hitch/store/internal/mvcc"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("Live restore verification failed; keep ingress closed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	if len(os.Args) != 1 {
		return errors.New("restore verification uses environment variables and rejects command-line arguments")
	}
	cut := os.Getenv("HITCH_VERIFY_CUT_DIR")
	if strings.TrimSpace(cut) == "" {
		return errors.New("HITCH_VERIFY_CUT_DIR must name the completed cut")
	}
	requested, err := config.ParseIncarnation(os.Getenv("HITCH_CLUSTER_INCARNATION"))
	if err != nil {
		return err
	}
	seeds, err := config.ParseSeedStores(os.Getenv("HITCH_STORE_SEEDS"))
	if err != nil {
		return fmt.Errorf("HITCH_STORE_SEEDS: %w", err)
	}
	credentials, err := identity.Load(identity.Files{
		CAFile: os.Getenv("HITCH_TLS_CA_FILE"), CertFile: os.Getenv("HITCH_TLS_CERT_FILE"), KeyFile: os.Getenv("HITCH_TLS_KEY_FILE"),
	}, identity.Identity{Role: identity.OperatorRole, ID: os.Getenv("HITCH_VERIFY_OPERATOR_ID")})
	if err != nil {
		return fmt.Errorf("load operator credentials: %w", err)
	}
	start := time.Now()
	verified, err := backup.Load(ctx, cut)
	if err != nil {
		return fmt.Errorf("validate source cut: %w", err)
	}
	manifest := verified.Manifest
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	stores := make(map[uint64]endpoint, len(seeds))
	for id, origin := range seeds {
		transport := credentials.ClientTransport(identity.Store(id))
		defer transport.CloseIdleConnections()
		stores[id] = endpoint{origin, &http.Client{Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	}
	report, err := backup.VerifyLive(ctx, manifest, requested, seeds,
		func(ctx context.Context) (backup.LiveLayout, error) { return inspectionLayout(ctx, stores) },
		func(ctx context.Context, route *cluster.ShardRoute) (mvcc.LogicalDigest, error) {
			return inspectionDigest(ctx, stores, route)
		})
	if err != nil {
		return err
	}
	for i, digest := range report.Digests {
		fmt.Printf("verified range %d records=%d sha256=%x\n", i, digest.Records, digest.SHA256)
	}
	_, err = fmt.Printf("Verified live restore cut=%s incarnation=%x ranges=%d cut_age=%s verification_time=%s\n",
		manifest.CutID, report.Incarnation, len(report.Digests), time.Since(manifest.CreatedAt).Round(time.Millisecond), time.Since(start).Round(time.Millisecond))
	return err
}

type endpoint struct {
	origin string
	http   *http.Client
}

func inspectionLayout(ctx context.Context, stores map[uint64]endpoint) (backup.LiveLayout, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ids := slices.Sorted(maps.Keys(stores))
	var last error
	for ctx.Err() == nil {
		for _, id := range ids {
			hop, done := context.WithTimeout(ctx, 1200*time.Millisecond)
			layout, retry, err := inspect[backup.LiveLayout](hop, stores[id], backup.InspectionLayoutPath, nil)
			done()
			if err == nil || !retry {
				return layout, err
			}
			last = err
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	return backup.LiveLayout{}, errors.Join(errors.New("no quorum-confirmed Catalog layout"), last, ctx.Err())
}

func inspectionDigest(ctx context.Context, stores map[uint64]endpoint, route *cluster.ShardRoute) (mvcc.LogicalDigest, error) {
	body, err := json.Marshal(backup.DigestRequest{Target: route.Target, Range: route.Range})
	if err != nil {
		return mvcc.LogicalDigest{}, err
	}
	election := time.Now().Add(10 * time.Second)
	var failures error
	for {
		failures = nil
		for _, replica := range route.Replicas {
			hop, done := context.WithTimeout(ctx, backup.InspectionTimeout+time.Second)
			digest, retry, err := inspect[mvcc.LogicalDigest](hop, stores[replica.Store.StoreId], backup.InspectionDigestPath, body)
			done()
			if err == nil || !retry {
				return digest, err
			}
			failures = errors.Join(failures, err)
		}
		if ctx.Err() != nil || time.Now().After(election) {
			return mvcc.LogicalDigest{}, errors.Join(errors.New("no quorum-confirmed shard digest"), failures, ctx.Err())
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func inspect[T any](ctx context.Context, peer endpoint, path string, body []byte) (value T, retry bool, err error) {
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
	}
	request, err := http.NewRequestWithContext(ctx, method, peer.origin+path, bytes.NewReader(body))
	if err != nil {
		return value, false, err
	}
	response, err := peer.http.Do(request)
	if err != nil {
		return value, true, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		detail, err := io.ReadAll(io.LimitReader(response.Body, 1024))
		return value, response.StatusCode == http.StatusServiceUnavailable,
			errors.Join(fmt.Errorf("%s returned %s: %s", peer.origin, response.Status, bytes.TrimSpace(detail)), err)
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, backup.InspectionMaxReply+1))
	if err != nil {
		return value, false, err
	}
	if len(raw) > backup.InspectionMaxReply {
		return value, false, errors.New("inspection response exceeds its size limit")
	}
	return value, false, json.Unmarshal(raw, &value)
}
