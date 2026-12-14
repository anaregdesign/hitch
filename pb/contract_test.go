package pb_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	"github.com/anaregdesign/hitch/pb/hitch/admin/v1/adminv1connect"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/pb/hitch/cluster/v1/clusterv1connect"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestPublicKVWireShape(t *testing.T) {
	const keyspace = "prod/orders.v1_alpha-0"
	apply := &kv.ApplyRequest{
		Keyspace:  keyspace,
		Checks:    []*kv.Check{{Key: []byte("guard"), Condition: &kv.Check_Existence{Existence: kv.Existence_EXISTENCE_ABSENT}}},
		Mutations: []*kv.Mutation{{Key: []byte("other"), Operation: &kv.Mutation_PutValue{PutValue: []byte{}}}},
	}
	fields := apply.ProtoReflect().Descriptor().Fields()
	if fields.Len() != 5 || fields.ByName("publications") == nil || fields.ByName("operation_id") == nil || fields.ByName("checks") == nil || fields.ByName("mutations") == nil {
		t.Fatal("public Apply must accept keyspace, checks, mutations, publications and operation ID")
	}
	for _, request := range []proto.Message{
		&kv.GetRequest{Keyspace: keyspace, Key: []byte("k")},
		&kv.BatchGetRequest{Keyspace: keyspace, Keys: [][]byte{[]byte("k")}},
		&kv.ScanRequest{Keyspace: keyspace},
		apply,
	} {
		message := request.ProtoReflect().Descriptor()
		t.Run(string(message.Name()), func(t *testing.T) {
			field := message.Fields().ByNumber(1)
			if field == nil || field.Name() != "keyspace" || field.Kind() != protoreflect.StringKind || field.Cardinality() != protoreflect.Optional {
				t.Fatalf("%s field 1 must be a singular string keyspace", message.Name())
			}
			checkWireRoundTrip(t, request)
		})
	}
}

func TestRaftIncarnationOnTheWire(t *testing.T) {
	incarnation := []byte("restored-cluster")
	manifestSum := sha256.Sum256([]byte("checkpoint-manifest"))
	chunkPayload := []byte("sorted-entries-chunk-0")
	chunkSum := sha256.Sum256(chunkPayload)
	checkWireRoundTrip(t, &cluster.SendMessagesRequest{ClusterIncarnation: incarnation})
	checkWireRoundTrip(t, &cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Header{
		Header: &cluster.SnapshotHeader{
			Shard:             &cluster.ShardTarget{ShardId: 4, RangeEpoch: 2, MembershipVersion: 1, ClusterIncarnation: incarnation},
			Source:            &cluster.RaftPeer{StoreId: 1, ReplicaId: 11},
			Target:            &cluster.RaftPeer{StoreId: 2, ReplicaId: 12},
			LastIncludedIndex: 900,
			LastIncludedTerm:  5,
			RaftMessage:       []byte("raft-snap"),
			SizeBytes:         uint64(1 << 32), // > 4 GiB checkpoint size
			PayloadSha256:     manifestSum[:],
			FormatVersion:     6,
			TotalChunks:       1024,
			StartChunkIndex:   128,
			StartOffsetBytes:  uint64(128) << 22,
			TotalEntries:      25000000,
		},
	}})
	checkWireRoundTrip(t, &cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Chunk{
		Chunk: &cluster.SnapshotChunk{
			ChunkIndex:  128,
			OffsetBytes: uint64(128) << 22,
			Kind:        cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_SORTED_ENTRIES,
			ChunkSha256: chunkSum[:],
			Data:        chunkPayload,
		},
	}})
}

func TestChunkedCheckpointAndProgressOverConnect(t *testing.T) {
	incarnation := []byte("cluster-v6")
	manifestSum := sha256.Sum256([]byte("full-checkpoint"))
	chunkData := []byte("chunk-1-entries")
	chunkSum := sha256.Sum256(chunkData)

	progressReq := &cluster.QuerySnapshotProgressRequest{
		Shard:             &cluster.ShardTarget{ShardId: 7, RangeEpoch: 3, MembershipVersion: 2, ClusterIncarnation: incarnation},
		Target:            &cluster.RaftPeer{StoreId: 2, ReplicaId: 22},
		LastIncludedIndex: 1024,
		LastIncludedTerm:  4,
		PayloadSha256:     manifestSum[:],
		FormatVersion:     6,
	}
	header := &cluster.SnapshotHeader{
		Shard:             progressReq.Shard,
		Source:            &cluster.RaftPeer{StoreId: 1, ReplicaId: 21},
		Target:            progressReq.Target,
		LastIncludedIndex: 1024,
		LastIncludedTerm:  4,
		RaftMessage:       []byte("snap-meta"),
		SizeBytes:         4096 + uint64(len(chunkData)),
		PayloadSha256:     manifestSum[:],
		FormatVersion:     6,
		TotalChunks:       2,
		StartChunkIndex:   1,
		StartOffsetBytes:  4096,
		TotalEntries:      99,
	}
	chunk := &cluster.SnapshotChunk{
		ChunkIndex:  1,
		OffsetBytes: 4096,
		Kind:        cluster.SnapshotChunkKind_SNAPSHOT_CHUNK_KIND_SORTED_ENTRIES,
		ChunkSha256: chunkSum[:],
		Data:        chunkData,
	}

	mux := http.NewServeMux()
	queryProc := clusterv1connect.RaftTransportServiceQuerySnapshotProgressProcedure
	mux.Handle(queryProc, connect.NewUnaryHandler(queryProc, func(_ context.Context, req *connect.Request[cluster.QuerySnapshotProgressRequest]) (*connect.Response[cluster.QuerySnapshotProgressResponse], error) {
		if !proto.Equal(req.Msg, progressReq) {
			t.Errorf("decoded QuerySnapshotProgressRequest %v, want %v", req.Msg, progressReq)
		}
		return connect.NewResponse(&cluster.QuerySnapshotProgressResponse{
			VerifiedChunks: 1,
			VerifiedBytes:  4096,
		}), nil
	}))
	installProc := clusterv1connect.RaftTransportServiceInstallSnapshotProcedure
	mux.Handle(installProc, connect.NewClientStreamHandler(installProc, func(_ context.Context, stream *connect.ClientStream[cluster.InstallSnapshotRequest]) (*connect.Response[cluster.InstallSnapshotResponse], error) {
		if !stream.Receive() || !proto.Equal(stream.Msg().GetHeader(), header) {
			t.Errorf("first frame header = %v, want %v (err=%v)", stream.Msg().GetHeader(), header, stream.Err())
		}
		if !stream.Receive() || !proto.Equal(stream.Msg().GetChunk(), chunk) {
			t.Errorf("second frame chunk = %v, want %v (err=%v)", stream.Msg().GetChunk(), chunk, stream.Err())
		}
		if stream.Receive() {
			t.Errorf("unexpected trailing frame: %v", stream.Msg())
		}
		if err := stream.Err(); err != nil {
			return nil, err
		}
		return connect.NewResponse(&cluster.InstallSnapshotResponse{
			LastIncludedIndex: header.LastIncludedIndex,
			VerifiedChunks:    2,
			VerifiedBytes:     header.SizeBytes,
		}), nil
	}))

	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)
	client := clusterv1connect.NewRaftTransportServiceClient(server.Client(), server.URL)

	progress, err := client.QuerySnapshotProgress(t.Context(), connect.NewRequest(progressReq))
	if err != nil {
		t.Fatal(err)
	}
	if progress.Msg.GetVerifiedChunks() != 1 || progress.Msg.GetVerifiedBytes() != 4096 {
		t.Fatalf("unexpected progress response: %v", progress.Msg)
	}

	stream := client.InstallSnapshot(t.Context())
	if err := stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Header{Header: header}}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&cluster.InstallSnapshotRequest{Frame: &cluster.InstallSnapshotRequest_Chunk{Chunk: chunk}}); err != nil {
		t.Fatal(err)
	}
	installed, err := stream.CloseAndReceive()
	if err != nil {
		t.Fatal(err)
	}
	if installed.Msg.GetLastIncludedIndex() != 1024 || installed.Msg.GetVerifiedChunks() != 2 || installed.Msg.GetVerifiedBytes() != header.SizeBytes {
		t.Fatalf("unexpected InstallSnapshotResponse: %v", installed.Msg)
	}
}

func checkWireRoundTrip(t *testing.T, message proto.Message) {
	t.Helper()
	wire, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	got := message.ProtoReflect().New().Interface()
	if err := proto.Unmarshal(wire, got); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, message) {
		t.Fatalf("decoded %v, want %v", got, message)
	}
}

func TestTopologyOperationIDOverConnect(t *testing.T) {
	id := &cluster.TopologyChangeId{ClusterIncarnation: []byte("restored-cluster"), RequestId: []byte("0123456789abcdef")}
	split := &cluster.SubmitTopologyChangeRequest{Id: id, Change: &cluster.SubmitTopologyChangeRequest_SplitShard{
		SplitShard: &cluster.SplitShard{
			Target:           &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: id.ClusterIncarnation},
			PhysicalSplitKey: []byte("default\x00m"),
		},
	}}
	mux := http.NewServeMux()
	submit := clusterv1connect.TopologyAdminServiceSubmitTopologyChangeProcedure
	mux.Handle(submit, connect.NewUnaryHandler(submit, func(_ context.Context, req *connect.Request[cluster.SubmitTopologyChangeRequest]) (*connect.Response[cluster.SubmitTopologyChangeResponse], error) {
		if !proto.Equal(req.Msg, split) {
			t.Errorf("decoded topology request %v, want %v", req.Msg, split)
		}
		return connect.NewResponse(&cluster.SubmitTopologyChangeResponse{Operation: &cluster.TopologyChange{Id: req.Msg.Id}}), nil
	}))
	get := clusterv1connect.TopologyAdminServiceGetTopologyChangeProcedure
	mux.Handle(get, connect.NewUnaryHandler(get, func(_ context.Context, req *connect.Request[cluster.GetTopologyChangeRequest]) (*connect.Response[cluster.GetTopologyChangeResponse], error) {
		return connect.NewResponse(&cluster.GetTopologyChangeResponse{Operation: &cluster.TopologyChange{Id: req.Msg.Id}}), nil
	}))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := clusterv1connect.NewTopologyAdminServiceClient(server.Client(), server.URL)
	submitted, err := client.SubmitTopologyChange(t.Context(), connect.NewRequest(split))
	if err != nil {
		t.Fatal(err)
	}
	observed, err := client.GetTopologyChange(t.Context(), connect.NewRequest(&cluster.GetTopologyChangeRequest{Id: submitted.Msg.GetOperation().GetId()}))
	if err != nil {
		t.Fatal(err)
	}
	if got := observed.Msg.GetOperation().GetId(); !proto.Equal(got, id) {
		t.Fatalf("GetTopologyChange returned %v, want %v", got, id)
	}
}

func TestMergeAndClusterProtocolOverConnect(t *testing.T) {
	inc := []byte("cluster-incarnation-v6")
	leftTarget := &cluster.ShardTarget{ShardId: 2, RangeEpoch: 4, MembershipVersion: 1, ClusterIncarnation: inc}
	rightTarget := &cluster.ShardTarget{ShardId: 3, RangeEpoch: 5, MembershipVersion: 1, ClusterIncarnation: inc}
	mergeID := &cluster.TopologyChangeId{ClusterIncarnation: inc, RequestId: []byte("merge-0123456789")}
	mergeReq := &cluster.SubmitTopologyChangeRequest{
		Id: mergeID,
		Change: &cluster.SubmitTopologyChangeRequest_MergeShard{
			MergeShard: &cluster.MergeShard{
				LeftTarget:  leftTarget,
				RightTarget: rightTarget,
			},
		},
	}

	leftRoute := &cluster.ShardRoute{
		Target: leftTarget,
		Range:  &cluster.PhysicalKeyRange{Start: []byte("default\x00a"), End: []byte("default\x00m")},
	}
	fencedRight := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 3, RangeEpoch: 6, MembershipVersion: 1, ClusterIncarnation: inc},
		Range:  &cluster.PhysicalKeyRange{Start: []byte("default\x00m"), End: []byte("default\x01")},
	}
	mergedRoute := &cluster.ShardRoute{
		Target: &cluster.ShardTarget{ShardId: 2, RangeEpoch: 7, MembershipVersion: 1, ClusterIncarnation: inc},
		Range:  &cluster.PhysicalKeyRange{Start: []byte("default\x00a"), End: []byte("default\x01")},
	}
	reconcileReq := &cluster.ReconcileStoreRequest{
		StoreId:            1,
		ClusterIncarnation: inc,
		Completed: &cluster.TopologyStepId{
			Change: mergeID,
			Kind:   cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_FENCE_MERGE_SOURCE,
		},
		Capabilities: &cluster.StoreCapabilities{
			MinProtocolVersion: 2,
			MaxProtocolVersion: 2,
			MinStorageFormat:   6,
			MaxStorageFormat:   6,
			BuildVersion:       "v0.6.0",
		},
		AppliedBackupHoldTs: 500,
	}
	reconcileResp := &cluster.ReconcileStoreResponse{
		Step: &cluster.TopologyStep{
			Id:     &cluster.TopologyStepId{Change: mergeID, Kind: cluster.TopologyStepKind_TOPOLOGY_STEP_KIND_ABSORB_MERGE_SOURCE},
			Source: leftRoute,
			Assignment: &cluster.TopologyStep_Merge{
				Merge: &cluster.MergeAssignment{
					LeftTarget:  leftRoute,
					RightSource: fencedRight,
					MergedRoute: mergedRoute,
				},
			},
		},
		ActiveProtocolVersion: 2,
		MinActiveBackupTs:     500,
	}

	mux := http.NewServeMux()
	submitProc := clusterv1connect.TopologyAdminServiceSubmitTopologyChangeProcedure
	mux.Handle(submitProc, connect.NewUnaryHandler(submitProc, func(_ context.Context, req *connect.Request[cluster.SubmitTopologyChangeRequest]) (*connect.Response[cluster.SubmitTopologyChangeResponse], error) {
		if !proto.Equal(req.Msg, mergeReq) {
			t.Errorf("decoded merge request %v, want %v", req.Msg, mergeReq)
		}
		return connect.NewResponse(&cluster.SubmitTopologyChangeResponse{
			Operation: &cluster.TopologyChange{
				Id:    mergeID,
				State: cluster.TopologyChangeState_TOPOLOGY_CHANGE_STATE_IN_PROGRESS,
			},
		}), nil
	}))
	getProtoProc := clusterv1connect.TopologyAdminServiceGetClusterProtocolProcedure
	mux.Handle(getProtoProc, connect.NewUnaryHandler(getProtoProc, func(_ context.Context, req *connect.Request[cluster.GetClusterProtocolRequest]) (*connect.Response[cluster.GetClusterProtocolResponse], error) {
		return connect.NewResponse(&cluster.GetClusterProtocolResponse{
			ClusterIncarnation:    inc,
			ActiveProtocolVersion: 1,
			Stores: []*cluster.StoreProtocolStatus{{
				Store:            &cluster.StoreEndpoint{StoreId: 1, Origin: "https://store-1.internal"},
				Capabilities:     reconcileReq.Capabilities,
				Reachable:        true,
				LastContactAgeMs: 25,
			}},
		}), nil
	}))
	upgradeProc := clusterv1connect.TopologyAdminServiceUpgradeClusterProtocolProcedure
	mux.Handle(upgradeProc, connect.NewUnaryHandler(upgradeProc, func(_ context.Context, req *connect.Request[cluster.UpgradeClusterProtocolRequest]) (*connect.Response[cluster.UpgradeClusterProtocolResponse], error) {
		return connect.NewResponse(&cluster.UpgradeClusterProtocolResponse{
			ClusterIncarnation:    req.Msg.GetClusterIncarnation(),
			ActiveProtocolVersion: req.Msg.GetTargetProtocolVersion(),
		}), nil
	}))
	reconcileProc := clusterv1connect.PlacementServiceReconcileStoreProcedure
	mux.Handle(reconcileProc, connect.NewUnaryHandler(reconcileProc, func(_ context.Context, req *connect.Request[cluster.ReconcileStoreRequest]) (*connect.Response[cluster.ReconcileStoreResponse], error) {
		if !proto.Equal(req.Msg, reconcileReq) {
			t.Errorf("decoded reconcile request %v, want %v", req.Msg, reconcileReq)
		}
		return connect.NewResponse(reconcileResp), nil
	}))
	lookupProc := clusterv1connect.PlacementServiceLookupShardProcedure
	mux.Handle(lookupProc, connect.NewUnaryHandler(lookupProc, func(_ context.Context, _ *connect.Request[cluster.LookupShardRequest]) (*connect.Response[cluster.LookupShardResponse], error) {
		return connect.NewResponse(&cluster.LookupShardResponse{
			Route:                 mergedRoute,
			ActiveProtocolVersion: 2,
		}), nil
	}))

	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	topoClient := clusterv1connect.NewTopologyAdminServiceClient(server.Client(), server.URL)
	placementClient := clusterv1connect.NewPlacementServiceClient(server.Client(), server.URL)

	if _, err := topoClient.SubmitTopologyChange(t.Context(), connect.NewRequest(mergeReq)); err != nil {
		t.Fatal(err)
	}
	status, err := topoClient.GetClusterProtocol(t.Context(), connect.NewRequest(&cluster.GetClusterProtocolRequest{ClusterIncarnation: inc}))
	if err != nil {
		t.Fatal(err)
	}
	if status.Msg.GetActiveProtocolVersion() != 1 || len(status.Msg.GetStores()) != 1 || !status.Msg.GetStores()[0].GetReachable() {
		t.Fatalf("unexpected GetClusterProtocolResponse: %v", status.Msg)
	}
	upgraded, err := topoClient.UpgradeClusterProtocol(t.Context(), connect.NewRequest(&cluster.UpgradeClusterProtocolRequest{
		ClusterIncarnation:    inc,
		TargetProtocolVersion: 2,
	}))
	if err != nil || upgraded.Msg.GetActiveProtocolVersion() != 2 {
		t.Fatalf("UpgradeClusterProtocol returned %v, %v", upgraded, err)
	}
	reconciled, err := placementClient.ReconcileStore(t.Context(), connect.NewRequest(reconcileReq))
	if err != nil || !proto.Equal(reconciled.Msg, reconcileResp) {
		t.Fatalf("ReconcileStore returned %v (%v), want %v", reconciled, err, reconcileResp)
	}
	lookedUp, err := placementClient.LookupShard(t.Context(), connect.NewRequest(&cluster.LookupShardRequest{PhysicalKey: []byte("default\x00z")}))
	if err != nil || lookedUp.Msg.GetActiveProtocolVersion() != 2 || !proto.Equal(lookedUp.Msg.GetRoute(), mergedRoute) {
		t.Fatalf("LookupShard returned %v, %v", lookedUp, err)
	}
}

func TestOnlineBackupAndMergeExportStreamsOverConnect(t *testing.T) {
	inc := []byte("cluster-backup-inc")
	backupID := []byte("backup-id-16byte")
	pin := &cluster.OnlineBackupPin{
		ClusterIncarnation: inc,
		BackupId:           backupID,
		BackupTs:           777,
		TtlMs:              60000,
		LeaseRemainingMs:   59900,
		ExpiresUnixMs:      1760000000000,
	}
	rangeSum := sha256.Sum256([]byte("backup-records"))
	mergeSum := sha256.Sum256([]byte("merge-entries"))

	mux := http.NewServeMux()
	beginProc := clusterv1connect.BackupAdminServiceBeginOnlineBackupProcedure
	mux.Handle(beginProc, connect.NewUnaryHandler(beginProc, func(_ context.Context, req *connect.Request[cluster.BeginOnlineBackupRequest]) (*connect.Response[cluster.BeginOnlineBackupResponse], error) {
		if string(req.Msg.GetBackupId()) != string(backupID) || req.Msg.GetTtlMs() != 60000 {
			t.Errorf("unexpected BeginOnlineBackupRequest: %v", req.Msg)
		}
		return connect.NewResponse(&cluster.BeginOnlineBackupResponse{Pin: pin}), nil
	}))
	renewProc := clusterv1connect.BackupAdminServiceRenewOnlineBackupProcedure
	mux.Handle(renewProc, connect.NewUnaryHandler(renewProc, func(_ context.Context, req *connect.Request[cluster.RenewOnlineBackupRequest]) (*connect.Response[cluster.RenewOnlineBackupResponse], error) {
		if req.Msg.GetExpectedBackupTs() != pin.BackupTs {
			t.Errorf("unexpected RenewOnlineBackupRequest: %v", req.Msg)
		}
		return connect.NewResponse(&cluster.RenewOnlineBackupResponse{Pin: pin}), nil
	}))
	getBackupProc := clusterv1connect.BackupAdminServiceGetOnlineBackupProcedure
	mux.Handle(getBackupProc, connect.NewUnaryHandler(getBackupProc, func(_ context.Context, _ *connect.Request[cluster.GetOnlineBackupRequest]) (*connect.Response[cluster.GetOnlineBackupResponse], error) {
		return connect.NewResponse(&cluster.GetOnlineBackupResponse{
			ClusterIncarnation: inc,
			MinActiveBackupTs:  777,
			ActivePins:         []*cluster.OnlineBackupPin{pin},
		}), nil
	}))
	releaseProc := clusterv1connect.BackupAdminServiceReleaseOnlineBackupProcedure
	mux.Handle(releaseProc, connect.NewUnaryHandler(releaseProc, func(_ context.Context, req *connect.Request[cluster.ReleaseOnlineBackupRequest]) (*connect.Response[cluster.ReleaseOnlineBackupResponse], error) {
		if req.Msg.GetExpectedBackupTs() != pin.BackupTs {
			t.Errorf("unexpected ReleaseOnlineBackupRequest: %v", req.Msg)
		}
		return connect.NewResponse(&cluster.ReleaseOnlineBackupResponse{}), nil
	}))

	exportBackupProc := clusterv1connect.StoreBackupServiceExportBackupRangeProcedure
	mux.Handle(exportBackupProc, connect.NewServerStreamHandler(exportBackupProc, func(_ context.Context, req *connect.Request[cluster.ExportBackupRangeRequest], stream *connect.ServerStream[cluster.ExportBackupRangeResponse]) error {
		route := &cluster.ShardRoute{
			Target: req.Msg.GetTarget(),
			Range:  &cluster.PhysicalKeyRange{Start: []byte("default\x00a"), End: []byte("default\x00m")},
		}
		if err := stream.Send(&cluster.ExportBackupRangeResponse{Frame: &cluster.ExportBackupRangeResponse_Header{
			Header: &cluster.BackupRangeHeader{
				Route:         route,
				ExportedRange: route.Range,
				AppliedIndex:  42,
			},
		}}); err != nil {
			return err
		}
		if err := stream.Send(&cluster.ExportBackupRangeResponse{Frame: &cluster.ExportBackupRangeResponse_Batch{
			Batch: &cluster.BackupRecordBatch{Records: []*cluster.BackupRecord{{
				Keyspace:   "default",
				LogicalKey: []byte("alpha"),
				Value:      []byte("v1"),
				Revision:   []byte{0, 0, 0, 0, 0, 0, 2, 10},
				CommitTs:   522,
			}}},
		}}); err != nil {
			return err
		}
		return stream.Send(&cluster.ExportBackupRangeResponse{Frame: &cluster.ExportBackupRangeResponse_Complete{
			Complete: &cluster.BackupRangeComplete{
				CoveredEnd:  []byte("default\x00m"),
				RecordCount: 1,
				RangeSha256: rangeSum[:],
			},
		}})
	}))

	exportMergeProc := clusterv1connect.StoreMergeServiceExportMergeSourceProcedure
	mux.Handle(exportMergeProc, connect.NewServerStreamHandler(exportMergeProc, func(_ context.Context, req *connect.Request[cluster.ExportMergeSourceRequest], stream *connect.ServerStream[cluster.ExportMergeSourceResponse]) error {
		if err := stream.Send(&cluster.ExportMergeSourceResponse{Frame: &cluster.ExportMergeSourceResponse_Header{
			Header: &cluster.MergeSourceHeader{
				SourceRoute: &cluster.ShardRoute{
					Target: req.Msg.GetSourceTarget(),
					Range:  &cluster.PhysicalKeyRange{Start: []byte("default\x00m"), End: []byte("default\x01")},
				},
				AppliedIndex: 88,
				PhaseFloor:   700,
				ReadFence:    750,
				HighWaterTs:  760,
				ReadFloor:    100,
			},
		}}); err != nil {
			return err
		}
		if err := stream.Send(&cluster.ExportMergeSourceResponse{Frame: &cluster.ExportMergeSourceResponse_Batch{
			Batch: &cluster.MergeSourceBatch{Entries: []*cluster.MergeSourceEntry{{
				StorageKey: []byte("vdefault\x00m"),
				Value:      []byte("encoded-mvcc"),
			}}},
		}}); err != nil {
			return err
		}
		return stream.Send(&cluster.ExportMergeSourceResponse{Frame: &cluster.ExportMergeSourceResponse_Complete{
			Complete: &cluster.MergeSourceComplete{
				EntryCount:    1,
				PayloadSha256: mergeSum[:],
			},
		}})
	}))

	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	backupAdmin := clusterv1connect.NewBackupAdminServiceClient(server.Client(), server.URL)
	storeBackup := clusterv1connect.NewStoreBackupServiceClient(server.Client(), server.URL)
	storeMerge := clusterv1connect.NewStoreMergeServiceClient(server.Client(), server.URL)

	began, err := backupAdmin.BeginOnlineBackup(t.Context(), connect.NewRequest(&cluster.BeginOnlineBackupRequest{
		ClusterIncarnation: inc,
		BackupId:           backupID,
		TtlMs:              60000,
	}))
	if err != nil || !proto.Equal(began.Msg.GetPin(), pin) {
		t.Fatalf("BeginOnlineBackup returned %v, %v", began, err)
	}
	if _, err := backupAdmin.RenewOnlineBackup(t.Context(), connect.NewRequest(&cluster.RenewOnlineBackupRequest{
		ClusterIncarnation: inc,
		BackupId:           backupID,
		TtlMs:              60000,
		ExpectedBackupTs:   began.Msg.GetPin().GetBackupTs(),
	})); err != nil {
		t.Fatal(err)
	}
	listed, err := backupAdmin.GetOnlineBackup(t.Context(), connect.NewRequest(&cluster.GetOnlineBackupRequest{ClusterIncarnation: inc}))
	if err != nil || listed.Msg.GetMinActiveBackupTs() != 777 || len(listed.Msg.GetActivePins()) != 1 {
		t.Fatalf("GetOnlineBackup returned %v, %v", listed, err)
	}

	backupStream, err := storeBackup.ExportBackupRange(t.Context(), connect.NewRequest(&cluster.ExportBackupRangeRequest{
		Target:        &cluster.ShardTarget{ShardId: 2, RangeEpoch: 1, MembershipVersion: 1, ClusterIncarnation: inc},
		BackupId:      backupID,
		BackupTs:      777,
		PhysicalRange: &cluster.PhysicalKeyRange{Start: []byte("default\x00"), End: nil},
		MaxChunkBytes: 1 << 20,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer backupStream.Close()
	if !backupStream.Receive() || backupStream.Msg().GetHeader().GetAppliedIndex() != 42 {
		t.Fatalf("expected backup header frame, got %v (%v)", backupStream.Msg(), backupStream.Err())
	}
	if !backupStream.Receive() || len(backupStream.Msg().GetBatch().GetRecords()) != 1 {
		t.Fatalf("expected backup batch frame, got %v (%v)", backupStream.Msg(), backupStream.Err())
	}
	if !backupStream.Receive() || backupStream.Msg().GetComplete().GetRecordCount() != 1 {
		t.Fatalf("expected backup complete frame, got %v (%v)", backupStream.Msg(), backupStream.Err())
	}
	if backupStream.Receive() || backupStream.Err() != nil {
		t.Fatalf("unexpected extra frame or stream error: %v", backupStream.Err())
	}

	if _, err := backupAdmin.ReleaseOnlineBackup(t.Context(), connect.NewRequest(&cluster.ReleaseOnlineBackupRequest{
		ClusterIncarnation: inc,
		BackupId:           backupID,
		ExpectedBackupTs:   began.Msg.GetPin().GetBackupTs(),
	})); err != nil {
		t.Fatal(err)
	}

	mergeStream, err := storeMerge.ExportMergeSource(t.Context(), connect.NewRequest(&cluster.ExportMergeSourceRequest{
		SourceTarget:  &cluster.ShardTarget{ShardId: 3, RangeEpoch: 6, MembershipVersion: 1, ClusterIncarnation: inc},
		LeftTarget:    &cluster.ShardTarget{ShardId: 2, RangeEpoch: 4, MembershipVersion: 1, ClusterIncarnation: inc},
		MaxChunkBytes: 1 << 20,
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer mergeStream.Close()
	if !mergeStream.Receive() || mergeStream.Msg().GetHeader().GetHighWaterTs() != 760 {
		t.Fatalf("expected merge header frame, got %v (%v)", mergeStream.Msg(), mergeStream.Err())
	}
	if !mergeStream.Receive() || len(mergeStream.Msg().GetBatch().GetEntries()) != 1 {
		t.Fatalf("expected merge batch frame, got %v (%v)", mergeStream.Msg(), mergeStream.Err())
	}
	if !mergeStream.Receive() || mergeStream.Msg().GetComplete().GetEntryCount() != 1 {
		t.Fatalf("expected merge complete frame, got %v (%v)", mergeStream.Msg(), mergeStream.Err())
	}
	if mergeStream.Receive() || mergeStream.Err() != nil {
		t.Fatalf("unexpected extra frame or merge stream error: %v", mergeStream.Err())
	}
}

func TestRotationMismatchOverConnect(t *testing.T) {
	desired := sha256.Sum256([]byte("desired"))
	active := sha256.Sum256([]byte("active"))
	request := &admin.RotateCredentialsRequest{
		Target:            &admin.InstanceTarget{Instance: &admin.InstanceTarget_StoreId{StoreId: 3}},
		DesiredGeneration: desired[:],
	}
	want := &admin.CredentialRotationFailure{
		Reason:           admin.CredentialRotationFailureReason_CREDENTIAL_ROTATION_FAILURE_REASON_GENERATION_MISMATCH,
		ActiveGeneration: active[:],
	}
	detail, err := connect.NewErrorDetail(want)
	if err != nil {
		t.Fatal(err)
	}
	method := adminv1connect.CredentialAdminServiceRotateCredentialsProcedure
	server := httptest.NewServer(connect.NewUnaryHandler(method, func(_ context.Context, req *connect.Request[admin.RotateCredentialsRequest]) (*connect.Response[admin.RotateCredentialsResponse], error) {
		if !proto.Equal(req.Msg, request) {
			t.Errorf("decoded rotation request %v, want %v", req.Msg, request)
		}
		mismatch := connect.NewError(connect.CodeFailedPrecondition, errors.New("staged generation differs"))
		mismatch.AddDetail(detail)
		return nil, mismatch
	}))
	t.Cleanup(server.Close)
	client := adminv1connect.NewCredentialAdminServiceClient(server.Client(), server.URL)
	_, err = client.RotateCredentials(t.Context(), connect.NewRequest(request))
	var rpcErr *connect.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code() != connect.CodeFailedPrecondition || len(rpcErr.Details()) != 1 {
		t.Fatalf("expected a FailedPrecondition with one detail, got %v", err)
	}
	got, err := rpcErr.Details()[0].Value()
	if err != nil || !proto.Equal(got, want) {
		t.Fatalf("decoded detail %v (error %v), want %v", got, err, want)
	}
}
