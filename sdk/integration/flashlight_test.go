package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/anaregdesign/hitch/sdk"
)

func TestFlashlightCompose(t *testing.T) {
	env := os.Getenv("HITCH_COMPOSE_FIXTURE_ENV")
	if env == "" {
		t.Skip("set HITCH_COMPOSE_FIXTURE_ENV to the running Compose fixture's environment file")
	}
	dir := filepath.Dir(env)
	client := newGatewayClient(t, loadRoots(t, dir), loadCertificate(t, filepath.Join(dir, "client")),
		"https://localhost:18451", "https://localhost:18452")
	exerciseFlashlight(t, keyspace(t, client, sdk.DefaultKeyspace), keyspace(t, client, "secondary"))
}

func TestFlashlightDirect(t *testing.T) {
	dir := os.Getenv("HITCH_COMPOSE_DIRECT_PKI_DIR")
	if dir == "" {
		t.Skip("set HITCH_COMPOSE_DIRECT_PKI_DIR and run this test on the three-Store fixture network")
	}
	client, err := sdk.NewDirectClient(sdk.DirectConfig{
		SeedStores: []sdk.SeedStore{
			{StoreID: 1, Origin: "https://store-1:8443"},
			{StoreID: 2, Origin: "https://store-2:8443"},
			{StoreID: 3, Origin: "https://store-3:8443"},
		},
		Credentials: sdk.Credentials{
			Certificate: loadCertificate(t, filepath.Join(dir, "coordinator")),
			RootCAs:     loadRoots(t, dir),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	first, err := client.Keyspace(sdk.DefaultKeyspace)
	if err != nil {
		t.Fatal(err)
	}
	if first.Name() != sdk.DefaultKeyspace {
		t.Fatalf("first.Name() = %q, want %q", first.Name(), sdk.DefaultKeyspace)
	}
	second, err := client.Keyspace("secondary")
	if err != nil {
		t.Fatal(err)
	}
	exerciseFlashlight(t, first, second)
	exerciseDirectMultiShardBatchGetKeys(t, first)
}

func exerciseDirectMultiShardBatchGetKeys(t *testing.T, space *sdk.Keyspace) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	tag := hex.EncodeToString(nonce[:])
	mutations := make([]*sdk.Mutation, 0, 140)
	keys := make([][]byte, 0, 145)
	for i := range 140 {
		lane := byte(0x10)
		if i%2 == 1 {
			lane = 0xe0
		}
		k := append([]byte{lane}, (tag + "/" + hex.EncodeToString([]byte{byte(i)}))...)
		mutations = append(mutations, &sdk.Mutation{
			Key:       k,
			Operation: &sdk.Mutation_PutValue{PutValue: []byte{byte(i)}},
		})
		keys = append(keys, k)
	}
	missing := append([]byte{0x90}, (tag + "/missing")...)
	keys = append(keys, keys[0], missing, keys[1])
	if _, err := space.ApplyMutations(ctx, mutations); err != nil {
		t.Fatalf("ApplyMutations: %v", err)
	}
	results, err := space.BatchGetKeys(ctx, keys)
	if err != nil || len(results) != len(keys) {
		t.Fatalf("BatchGetKeys: len=%d, err=%v", len(results), err)
	}
	for i := range 140 {
		if got := results[i].GetRecord().GetValue(); len(got) != 1 || got[0] != byte(i) {
			t.Fatalf("results[%d] = %x, want %02x", i, got, byte(i))
		}
	}
	if got := results[140].GetRecord().GetValue(); len(got) != 1 || got[0] != 0 {
		t.Fatalf("duplicate lower key = %x", got)
	}
	if results[141].GetRecord() != nil {
		t.Fatalf("missing key returned %v", results[141])
	}
	if got := results[142].GetRecord().GetValue(); len(got) != 1 || got[0] != 1 {
		t.Fatalf("duplicate upper key = %x", got)
	}
}

func exerciseFlashlight(t *testing.T, first, second kvKeyspace) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	var run [8]byte
	if _, err := rand.Read(run[:]); err != nil {
		t.Fatal(err)
	}
	prefix := "flashlight/" + hex.EncodeToString(run[:]) + "/"
	key := func(lane byte, suffix string) []byte {
		return append([]byte{lane}, (prefix + suffix)...)
	}

	// Place the grant and its token on opposite sides of the fixture's initial split.
	grant, token := key(0x20, "authorization-grants/redemption"), key(0xe0, "userinfo-tokens/redemption")
	waitGet(t, ctx, first, grant)
	put(t, ctx, first, grant, []byte("first issuer"))
	put(t, ctx, second, grant, []byte("second issuer"))
	redeem := func(space kvKeyspace, issuer string) {
		record := flashlightRecord(t, ctx, space, grant, []byte(issuer))
		request := &sdk.ApplyRequest{
			Checks: []*sdk.Check{
				flashlightRevision(grant, record.Revision),
				flashlightAbsent(token),
			},
			Mutations: []*sdk.Mutation{
				{Key: grant, Operation: &sdk.Mutation_Delete{Delete: new(sdk.Delete)}},
				flashlightPut(token, []byte(issuer+" access")),
			},
		}
		revision := flashlightApply(t, ctx, space, request)
		flashlightRecord(t, ctx, space, grant, nil)
		issued := flashlightRecord(t, ctx, space, token, []byte(issuer+" access"))
		if !bytes.Equal(issued.Revision, revision) {
			t.Fatal("the grant batch and its token have different revisions")
		}
		flashlightRejected(t, ctx, space, request)
		afterReplay := flashlightRecord(t, ctx, space, token, []byte(issuer+" access"))
		if !bytes.Equal(issued.Revision, afterReplay.Revision) {
			t.Fatal("a repeated redemption changed the issued token")
		}
	}
	redeem(first, "first issuer")
	flashlightRecord(t, ctx, second, grant, []byte("second issuer"))
	flashlightRecord(t, ctx, second, token, nil)
	redeem(second, "second issuer")

	reservation := key(0x21, "unique-email/test@example.invalid")
	account, duplicate := key(0xe1, "accounts/primary"), key(0xe1, "accounts/duplicate")
	create := func(document []byte, value string) *sdk.ApplyRequest {
		return &sdk.ApplyRequest{
			Checks: []*sdk.Check{flashlightAbsent(reservation)},
			Mutations: []*sdk.Mutation{
				flashlightPut(reservation, document),
				flashlightPut(document, []byte(value)),
			},
		}
	}
	flashlightApply(t, ctx, first, create(account, "old credential"))
	flashlightRejected(t, ctx, first, create(duplicate, "must not create"))
	flashlightRecord(t, ctx, first, reservation, account)
	flashlightRecord(t, ctx, first, duplicate, nil)
	flashlightApply(t, ctx, second, create(account, "other issuer credential"))

	// Recovery keeps the account key, replaces the credential, and revokes the old session.
	session := key(0x22, "sessions/old")
	put(t, ctx, first, session, []byte("active"))
	original := flashlightRecord(t, ctx, first, account, []byte("old credential"))
	recovery := &sdk.ApplyRequest{
		Checks: []*sdk.Check{flashlightRevision(account, original.Revision)},
		Mutations: []*sdk.Mutation{
			flashlightPut(account, []byte("replacement credential")),
			{Key: session, Operation: &sdk.Mutation_Delete{Delete: new(sdk.Delete)}},
		},
	}
	flashlightApply(t, ctx, first, recovery)
	flashlightRejected(t, ctx, first, recovery)
	flashlightRecord(t, ctx, first, session, nil)
	flashlightRecord(t, ctx, second, account, []byte("other issuer credential"))

	// Keep the index entry and document together for a guarded index lookup.
	indexStart := key(0xe1, "account-index/verified/")
	indexEnd := bytes.Clone(indexStart)
	indexEnd[len(indexEnd)-1]++
	indexKey := append(bytes.Clone(indexStart), []byte("primary")...)
	put(t, ctx, first, indexKey, account)
	view := flashlightIndexView(t, ctx, first, &sdk.KeyRange{Start: indexStart, End: indexEnd}, indexKey, account)
	query, err := first.BatchGet(ctx, &sdk.BatchGetRequest{Keys: [][]byte{account}, ReadView: view})
	if err != nil || len(query.GetResults()) != 1 || string(query.Results[0].GetRecord().GetValue()) != "replacement credential" {
		t.Fatalf("guarded index document = %v, %v", query, err)
	}
	if _, err := second.Get(ctx, &sdk.GetRequest{Key: account, ReadView: view}); !errors.Is(err, sdk.ErrReadViewChanged) {
		t.Fatalf("read view reused in another Keyspace: %v", err)
	}
	put(t, ctx, first, account, []byte("later credential"))
	if _, err := first.Get(ctx, &sdk.GetRequest{Key: account, ReadView: view}); !errors.Is(err, sdk.ErrReadViewChanged) {
		t.Fatalf("read view remained usable after the indexed document changed: %v", err)
	}
}

func flashlightIndexView(t *testing.T, ctx context.Context, space kvKeyspace, bounds *sdk.KeyRange, key, value []byte) []byte {
	t.Helper()
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		response, err := space.Scan(ctx, &sdk.ScanRequest{Range: bounds})
		if err == nil {
			if len(response.Records) != 1 || !bytes.Equal(response.Records[0].Key, key) ||
				!bytes.Equal(response.Records[0].Value, value) || len(response.NextPageToken) != 0 {
				t.Fatalf("index scan = %v", response)
			}
			if len(response.ReadView) > 0 {
				return response.ReadView
			}
		} else if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("index scan failed: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for index read view after intent cleanup: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func flashlightApply(t *testing.T, ctx context.Context, space kvKeyspace, request *sdk.ApplyRequest) []byte {
	t.Helper()
	response, err := flashlightAttempt(ctx, space, request)
	if err != nil || len(response.GetApplied().GetRevision()) == 0 {
		t.Fatalf("expected applied fixture transaction, received %v, %v", response, err)
	}
	return response.GetApplied().GetRevision()
}

func flashlightRejected(t *testing.T, ctx context.Context, space kvKeyspace, request *sdk.ApplyRequest) {
	t.Helper()
	response, err := flashlightAttempt(ctx, space, request)
	if err != nil || response.GetConditionFailed() == nil {
		t.Fatalf("expected a failed fixture condition, received %v, %v", response, err)
	}
}

func flashlightAttempt(ctx context.Context, space kvKeyspace, request *sdk.ApplyRequest) (*sdk.ApplyResponse, error) {
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		response, err := space.Apply(ctx, request)
		// A committed transaction can leave a secondary lock for asynchronous cleanup.
		if !errors.Is(err, sdk.ErrTransactionConflict) {
			return response, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func flashlightRecord(t *testing.T, ctx context.Context, space kvKeyspace, key, expected []byte) *sdk.Record {
	t.Helper()
	response, err := space.Get(ctx, &sdk.GetRequest{Key: key})
	record := response.GetRecord()
	if err != nil || (expected == nil && record != nil) ||
		(expected != nil && (record == nil || !bytes.Equal(record.Value, expected))) {
		t.Fatalf("read %x = %v, %v, expected %q", key, record, err, expected)
	}
	return record
}

func flashlightAbsent(key []byte) *sdk.Check {
	return &sdk.Check{Key: key, Condition: &sdk.Check_Existence{Existence: sdk.Existence_EXISTENCE_ABSENT}}
}

func flashlightRevision(key, revision []byte) *sdk.Check {
	return &sdk.Check{Key: key, Condition: &sdk.Check_Revision{Revision: revision}}
}

func flashlightPut(key, value []byte) *sdk.Mutation {
	return &sdk.Mutation{Key: key, Operation: &sdk.Mutation_PutValue{PutValue: value}}
}
