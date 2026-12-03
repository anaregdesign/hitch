package node

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/anaregdesign/hitch/store/internal/backup"
	"github.com/anaregdesign/hitch/store/internal/identity"
)

func (n *Node) acquireInspection(w http.ResponseWriter, r *http.Request) bool {
	if _, err := permit(r.Context(), identity.OperatorRole); err != nil {
		http.Error(w, "operator role required", http.StatusForbidden)
		return false
	}
	if !n.inspection.CompareAndSwap(false, true) {
		http.Error(w, "Store inspection already in progress", http.StatusServiceUnavailable)
		return false
	}
	return true
}

func (n *Node) inspectRestoreLayout(w http.ResponseWriter, r *http.Request) {
	if !n.acquireInspection(w, r) {
		return
	}
	defer n.inspection.Store(false)
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := n.catalogBarrier(ctx); err != nil {
		http.Error(w, "Catalog quorum is unavailable", http.StatusServiceUnavailable)
		return
	}
	inc, routes, err := n.catalog.InspectionRoutes(ctx, backup.InspectionMaxReply/4)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	writeInspection(w, backup.LiveLayout{Incarnation: inc, Routes: routes})
}

func (n *Node) inspectRestoreDigest(w http.ResponseWriter, r *http.Request) {
	if !n.acquireInspection(w, r) {
		return
	}
	defer n.inspection.Store(false)
	ctx, cancel := context.WithTimeout(r.Context(), backup.InspectionTimeout)
	defer cancel()
	controller := http.NewResponseController(w)
	if err := controller.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "could not bound inspection request", http.StatusServiceUnavailable)
		return
	}
	var request backup.DigestRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || request.Target == nil || request.Range == nil ||
		!errors.Is(decoder.Decode(new(json.RawMessage)), io.EOF) {
		http.Error(w, "invalid shard digest request", http.StatusBadRequest)
		return
	}
	replica, err := n.routeTarget(request.Target)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	if err := inspectionBarrier(ctx, replica); err != nil {
		http.Error(w, "shard quorum is unavailable", http.StatusServiceUnavailable)
		return
	}
	digest, index, err := replica.shardState.InspectDigest(ctx, request.Target, request.Range)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	if err := inspectionBarrier(ctx, replica); err != nil {
		http.Error(w, "shard quorum is no longer available", http.StatusServiceUnavailable)
		return
	}
	if err := n.validateCurrentReadReplica(replica, request.Target); err != nil ||
		!replica.shardState.ConfirmDigest(request.Target, request.Range, index) {
		http.Error(w, "shard changed during inspection", http.StatusConflict)
		return
	}
	writeInspection(w, digest)
}

func inspectionBarrier(ctx context.Context, replica *raftReplica) error {
	barrier, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return replica.raft.QuorumReadBarrier(barrier)
}

func writeInspection(w http.ResponseWriter, value any) {
	body, err := json.Marshal(value)
	if err != nil || len(body) > backup.InspectionMaxReply {
		http.Error(w, "could not encode complete inspection response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}
