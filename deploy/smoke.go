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
	"time"

	"connectrpc.com/connect"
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
	first, second, closeClient, err := connectKeyspaces(origin, pki, roots)
	if err != nil {
		return err
	}
	defer closeClient()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	low, high := []byte("release-smoke-acknowledged"), []byte{0xff, 's', 'm', 'o', 'k', 'e'}
	if err := waitForReads(ctx, first, low); err != nil {
		return err
	}
	switch os.Getenv("HITCH_SMOKE_PHASE") {
	case "write":
		// The first transaction spans the default split at Keyspace 1 / 0x80.
		if err := put(ctx, first, low, []*pb.Mutation{mutation(low, "lower"), mutation(high, "upper")}); err != nil {
			return err
		}
		if err := put(ctx, second, low, []*pb.Mutation{mutation(low, "another-keyspace")}); err != nil {
			return err
		}
	case "read":
	default:
		return fmt.Errorf("HITCH_SMOKE_PHASE must be write or read")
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
	return nil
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
		return gatewayKeyspace{1, client}, gatewayKeyspace{2, client}, transport.CloseIdleConnections, nil
	}
	client, err := sdk.NewClient(sdk.Config{
		SeedStores: []sdk.SeedStore{
			{StoreID: 1, Origin: "https://store-1:8443"},
			{StoreID: 2, Origin: "https://store-2:8443"},
			{StoreID: 3, Origin: "https://store-3:8443"},
		},
		Credentials: sdk.Credentials{Certificate: certificate, RootCAs: roots},
	})
	if err != nil {
		return nil, nil, nil, err
	}
	first, err := client.Keyspace(1)
	if err != nil {
		client.Close()
		return nil, nil, nil, err
	}
	second, err := client.Keyspace(2)
	if err != nil {
		client.Close()
		return nil, nil, nil, err
	}
	return first, second, client.Close, nil
}

type gatewayKeyspace struct {
	id     uint32
	client kvv1connect.KVServiceClient
}

func (s gatewayKeyspace) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	req.KeyspaceId = s.id
	reply, err := s.client.Get(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return reply.Msg, nil
}

func (s gatewayKeyspace) Apply(ctx context.Context, req *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	req.KeyspaceId = s.id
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
