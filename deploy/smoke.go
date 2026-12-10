//go:build ignore

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"github.com/anaregdesign/hitch/pb/hitch/kv/v1/kvv1connect"
	"github.com/anaregdesign/hitch/sdk"
)

func main() {
	if err := check(); err != nil {
		log.Fatal(err)
	}
}

func check() error {
	dir := os.Getenv("HITCH_SMOKE_PKI_DIR")
	origin := os.Getenv("HITCH_SMOKE_ORIGIN")
	role := "coordinator"
	if origin != "" {
		role = "client"
	}
	pki, err := tls.LoadX509KeyPair(filepath.Join(dir, role, "cert.pem"), filepath.Join(dir, role, "key.pem"))
	if err != nil {
		return err
	}
	ca, err := os.ReadFile(filepath.Join(dir, role, "ca.pem"))
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return fmt.Errorf("cannot read the fixture certificate authority")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	phase := os.Getenv("HITCH_SMOKE_PHASE")
	run := os.Getenv("HITCH_SMOKE_RUN")
	low := []byte("release-smoke-acknowledged" + run)
	high := append([]byte{0xff}, "smoke"+run...)
	if phase == "leader" && origin == "" {
		return reportShardLeader(ctx, pki, roots, low)
	}
	first, second, closeClient, err := connectKeyspaces(origin, pki, roots)
	if err != nil {
		return err
	}
	defer closeClient()
	if err := waitForReads(ctx, first, low); err != nil {
		return err
	}
	switch phase {
	case "migration-read":
		return readMigratedRecords(ctx, origin, pki, roots)
	case "write":
		// The first transaction spans the default split at Keyspace "default" / 0x80.
		if err := put(ctx, first, low, []*pb.Mutation{mutation(low, "lower"), mutation(high, "upper")}); err != nil {
			return err
		}
		if err := put(ctx, second, low, []*pb.Mutation{mutation(low, "another-keyspace")}); err != nil {
			return err
		}
	case "read":
	default:
		return fmt.Errorf("HITCH_SMOKE_PHASE must be write, read, migration-read or (direct only) leader")
	}
	for _, item := range []struct {
		space smokeKeyspace
		key   []byte
		want  string
	}{{first, low, "lower"}, {first, high, "upper"}, {second, low, "another-keyspace"}} {
		reply, err := item.space.Get(ctx, &pb.GetRequest{Key: item.key})
		if err != nil {
			return err
		}
		if !bytes.Equal(reply.GetRecord().GetValue(), []byte(item.want)) || len(reply.GetRecord().GetRevision()) == 0 {
			return fmt.Errorf("acknowledged key %x differs after failover", item.key)
		}
	}
	fmt.Printf("verified %s run %q: acknowledged 1PC and 2PC values in both Keyspaces\n", phase, run)
	return nil
}

func readMigratedRecords(ctx context.Context, origin string, certificate tls.Certificate, roots *x509.CertPool) error {
	openSpace, closeAll, err := connectSpaceOpener(origin, certificate, roots)
	if err != nil {
		return err
	}
	defer closeAll()
	binaryKey := []byte{0x48, 0x00, 0xff}
	for _, record := range []struct {
		space string
		key   []byte
		want  string
	}{
		{sdk.DefaultKeyspace, binaryKey, "written after restore"},
		{sdk.DefaultKeyspace, []byte{0xc2, 'b'}, "source upper shard"},
		{"secondary", binaryKey, "source namespace 2"},
		{"empty-check", binaryKey, ""},
		{"app", binaryKey, "prefix app"},
		{"app-2", binaryKey, "prefix app-2"},
		{"app/v2", binaryKey, "prefix app/v2"},
		{sdk.DefaultKeyspace, []byte{0x49, 'c'}, "legacy 2PC lower"},
		{sdk.DefaultKeyspace, []byte{0xa5, 'c'}, "legacy 2PC upper"},
	} {
		space, err := openSpace(record.space)
		if err != nil {
			return err
		}
		reply, err := space.Get(ctx, &pb.GetRequest{Key: record.key})
		if err != nil {
			return fmt.Errorf("read migrated key %s:%x: %w", record.space, record.key, err)
		}
		if reply.GetRecord() == nil || !bytes.Equal(reply.GetRecord().GetValue(), []byte(record.want)) || len(reply.GetRecord().GetRevision()) == 0 {
			return fmt.Errorf("migrated key %s:%x differs: %v", record.space, record.key, reply)
		}
	}
	fmt.Println("verified migration records")
	return nil
}

func connectSpaceOpener(origin string, certificate tls.Certificate, roots *x509.CertPool) (func(string) (smokeKeyspace, error), func(), error) {
	if origin != "" {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.Proxy = nil
		transport.TLSClientConfig = &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate}, RootCAs: roots,
		}
		client := kvv1connect.NewKVServiceClient(&http.Client{
			Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}, origin)
		return func(name string) (smokeKeyspace, error) {
			return gatewayKeyspace{name, client}, nil
		}, transport.CloseIdleConnections, nil
	}
	seeds, err := smokeSeeds()
	if err != nil {
		return nil, nil, err
	}
	client, err := sdk.NewClient(sdk.Config{
		SeedStores:  seeds,
		Credentials: sdk.Credentials{Certificate: certificate, RootCAs: roots},
	})
	if err != nil {
		return nil, nil, err
	}
	return func(name string) (smokeKeyspace, error) {
		return client.Keyspace(name)
	}, client.Close, nil
}

type smokeKeyspace interface {
	Get(context.Context, *pb.GetRequest) (*pb.GetResponse, error)
	Apply(context.Context, *pb.ApplyRequest) (*pb.ApplyResponse, error)
}

func connectKeyspaces(origin string, certificate tls.Certificate, roots *x509.CertPool) (smokeKeyspace, smokeKeyspace, func(), error) {
	if origin != "" {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.Proxy = nil
		transport.TLSClientConfig = &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate}, RootCAs: roots,
		}
		client := kvv1connect.NewKVServiceClient(&http.Client{
			Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}, origin)
		return gatewayKeyspace{sdk.DefaultKeyspace, client}, gatewayKeyspace{"secondary", client}, transport.CloseIdleConnections, nil
	}
	seeds, err := smokeSeeds()
	if err != nil {
		return nil, nil, nil, err
	}
	client, err := sdk.NewClient(sdk.Config{
		SeedStores:  seeds,
		Credentials: sdk.Credentials{Certificate: certificate, RootCAs: roots},
	})
	if err != nil {
		return nil, nil, nil, err
	}
	first, err := client.Keyspace(sdk.DefaultKeyspace)
	if err != nil {
		client.Close()
		return nil, nil, nil, err
	}
	second, err := client.Keyspace("secondary")
	if err != nil {
		client.Close()
		return nil, nil, nil, err
	}
	return first, second, client.Close, nil
}

func smokeSeeds() ([]sdk.SeedStore, error) {
	raw := os.Getenv("HITCH_SMOKE_STORE_SEEDS")
	if raw == "" {
		raw = "1=https://store-1:8443,2=https://store-2:8443,3=https://store-3:8443"
	}
	items := strings.Split(raw, ",")
	if len(items) != 3 {
		return nil, fmt.Errorf("HITCH_SMOKE_STORE_SEEDS must contain three ID=HTTPS origin entries")
	}
	seeds := make([]sdk.SeedStore, 0, len(items))
	for _, item := range items {
		id, origin, ok := strings.Cut(item, "=")
		number, err := strconv.ParseUint(id, 10, 64)
		if !ok || err != nil || number == 0 {
			return nil, fmt.Errorf("invalid ID in HITCH_SMOKE_STORE_SEEDS")
		}
		seeds = append(seeds, sdk.SeedStore{StoreID: number, Origin: origin})
	}
	return seeds, nil
}

func reportShardLeader(ctx context.Context, certificate tls.Certificate, roots *x509.CertPool, key []byte) error {
	seeds, err := smokeSeeds()
	if err != nil {
		return err
	}
	// Use the SDK's seed validation before probing the fixture's leader hint.
	client, err := sdk.NewClient(sdk.Config{SeedStores: seeds, Credentials: sdk.Credentials{
		Certificate: certificate, RootCAs: roots,
	}})
	if err != nil {
		return err
	}
	defer client.Close()
	request := &cluster.LookupShardRequest{PhysicalKey: append([]byte("default\x00"), key...)}
	for ctx.Err() == nil {
		for _, seed := range seeds {
			transport := &http.Transport{TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate}, RootCAs: roots,
				VerifyConnection: func(state tls.ConnectionState) error {
					expected := fmt.Sprintf("hitch://store/%d", seed.StoreID)
					for _, uri := range state.PeerCertificates[0].URIs {
						if uri.String() == expected {
							return nil
						}
					}
					return fmt.Errorf("unexpected Store identity for %s", seed.Origin)
				},
			}, ForceAttemptHTTP2: true}
			placement := clusterv1connect.NewPlacementServiceClient(&http.Client{Transport: transport,
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, seed.Origin)
			hop, cancel := context.WithTimeout(ctx, time.Second)
			reply, err := placement.LookupShard(hop, connect.NewRequest(request))
			cancel()
			transport.CloseIdleConnections()
			if err != nil {
				continue
			}
			route := reply.Msg.GetRoute()
			for _, replica := range route.GetReplicas() {
				if leader := route.GetLeaderReplicaId(); leader != 0 && replica.GetReplicaId() == leader {
					fmt.Printf("leader_store=%d\n", replica.GetStore().GetStoreId())
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	return fmt.Errorf("discover shard leader: %w", ctx.Err())
}

type gatewayKeyspace struct {
	name   string
	client kvv1connect.KVServiceClient
}

func (s gatewayKeyspace) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	req.Keyspace = s.name
	reply, err := s.client.Get(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return reply.Msg, nil
}

func (s gatewayKeyspace) Apply(ctx context.Context, req *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	req.Keyspace = s.name
	reply, err := s.client.Apply(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return reply.Msg, nil
}

func waitForReads(ctx context.Context, space smokeKeyspace, key []byte) error {
	for {
		request, cancel := context.WithTimeout(ctx, time.Second)
		_, err := space.Get(request, &pb.GetRequest{Key: key})
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("Hitch did not become ready: %w", err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func put(ctx context.Context, space smokeKeyspace, key []byte, mutations []*pb.Mutation) error {
	response, err := space.Apply(ctx, &pb.ApplyRequest{
		Checks:    []*pb.Check{{Key: key, Condition: &pb.Check_Existence{Existence: pb.Existence_EXISTENCE_ABSENT}}},
		Mutations: mutations,
	})
	if err != nil {
		return err
	}
	if len(response.GetApplied().GetRevision()) == 0 {
		return fmt.Errorf("conditional write did not return an applied revision: %v", response)
	}
	return nil
}

func mutation(key []byte, value string) *pb.Mutation {
	return &pb.Mutation{Key: key, Operation: &pb.Mutation_PutValue{PutValue: []byte(value)}}
}
