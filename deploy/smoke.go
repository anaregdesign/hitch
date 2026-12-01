//go:build ignore

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	pb "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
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
	pki, err := tls.LoadX509KeyPair(filepath.Join(dir, "client", "cert.pem"), filepath.Join(dir, "client", "key.pem"))
	if err != nil {
		return err
	}
	ca, err := os.ReadFile(filepath.Join(dir, "client", "ca.pem"))
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return fmt.Errorf("cannot read the fixture certificate authority")
	}
	client, err := sdk.NewClient(sdk.Config{Origins: []string{origin}, Certificate: pki, RootCAs: roots})
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	first, err := client.Keyspace(1)
	if err != nil {
		return err
	}
	second, err := client.Keyspace(2)
	if err != nil {
		return err
	}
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
		space *sdk.Keyspace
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

func waitForReads(ctx context.Context, space *sdk.Keyspace, key []byte) error {
	for {
		request, cancel := context.WithTimeout(ctx, time.Second)
		_, err := space.Get(request, &pb.GetRequest{Key: key})
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("Gateway did not become ready: %w", err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func put(ctx context.Context, space *sdk.Keyspace, key []byte, mutations []*pb.Mutation) error {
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
