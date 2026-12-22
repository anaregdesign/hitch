package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"

	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	"github.com/anaregdesign/hitch/store/internal/messaging"
	"google.golang.org/protobuf/proto"
)

const (
	// MaxBackupTimestamp leaves one allocatable timestamp after restore.
	// The Catalog reserves MaxUint64 for the exhausted outcome.
	MaxBackupTimestamp  uint64 = math.MaxUint64 - 2
	BackupIDBytes              = 16
	MaxBackupTTLMs      uint64 = 24 * 60 * 60 * 1000
	MaxActiveBackupPins        = 64
	backupKindBegin            = "begin"
	backupKindRenew            = "renew"
	backupKindRelease          = "release"
	backupKindReclaim          = "reclaim"
)

var ErrBackupPinExpired = errors.New("online backup pin has expired or is not active")

type backupPin struct {
	BackupID      []byte `json:"backup_id"`
	BackupTs      uint64 `json:"backup_ts"`
	TTLMs         uint64 `json:"ttl_ms"`
	ExpiresUnixMs uint64 `json:"expires_unix_ms"`
}

type backupState struct {
	Readers      []readerPin       `json:"readers,omitempty"`
	Pins         []*backupPin      `json:"pins,omitempty"`
	AppliedHolds map[uint64]uint64 `json:"applied_holds,omitempty"`
}

type backupCommandInput struct {
	// Older committed Begin entries could allocate MaxUint64-1. Replay
	// them verbatim even though that cut cannot be used for a new backup.
	RequireSuccessor   bool                         `json:"require_successor,omitempty"`
	Owner              string                       `json:"owner,omitempty"`
	ReaderRequest      *cluster.OpenSnapshotRequest `json:"reader_request,omitempty"`
	ReaderLease        *cluster.SnapshotLease       `json:"reader_lease,omitempty"`
	Kind               string                       `json:"kind"`
	NowUnixMs          uint64                       `json:"now_unix_ms"`
	ClusterIncarnation []byte                       `json:"cluster_incarnation"`
	BackupID           []byte                       `json:"backup_id,omitempty"`
	ExpectedBackupTs   uint64                       `json:"expected_backup_ts,omitempty"`
	TTLMs              uint64                       `json:"ttl_ms,omitempty"`
}

func (b *backupState) clone() *backupState {
	next := &backupState{
		AppliedHolds: make(map[uint64]uint64),
	}
	if b == nil {
		return next
	}
	if len(b.Pins) > 0 {
		next.Pins = make([]*backupPin, len(b.Pins))
		for i, pin := range b.Pins {
			cp := *pin
			cp.BackupID = bytes.Clone(pin.BackupID)
			next.Pins[i] = &cp
		}
	}
	next.Readers = slices.Clone(b.Readers) // immutable pins
	maps.Copy(next.AppliedHolds, b.AppliedHolds)
	return next
}

func marshalBackupState(b *backupState) ([]byte, error) {
	if b == nil {
		return json.Marshal(backupState{})
	}
	return json.Marshal(b)
}

func unmarshalBackupState(data []byte) (*backupState, error) {
	var rec backupState
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, err
	}
	seen := make(map[[BackupIDBytes]byte]bool, len(rec.Pins))
	for _, pin := range rec.Pins {
		if pin == nil || len(pin.BackupID) != BackupIDBytes || pin.BackupTs == 0 || pin.TTLMs == 0 || pin.TTLMs > MaxBackupTTLMs || pin.ExpiresUnixMs == 0 {
			return nil, ErrInvalid
		}
		var id [BackupIDBytes]byte
		copy(id[:], pin.BackupID)
		if seen[id] {
			return nil, ErrInvalid
		}
		seen[id] = true
	}
	if len(rec.Readers) > 0 {
		if err := rec.validateReaders(rec.Readers[0].Lease.GetClusterIncarnation(), math.MaxUint64); err != nil {
			return nil, err
		}
	}
	if rec.AppliedHolds == nil {
		rec.AppliedHolds = make(map[uint64]uint64)
	}
	return &rec, nil
}

func (t *topology) validateBackup(highWater uint64) error {
	if t == nil || t.backup == nil {
		return nil
	}
	seen := make(map[[BackupIDBytes]byte]bool, len(t.backup.Pins))
	for _, pin := range t.backup.Pins {
		if pin == nil || len(pin.BackupID) != BackupIDBytes || pin.BackupTs == 0 || pin.BackupTs > highWater ||
			pin.TTLMs == 0 || pin.TTLMs > MaxBackupTTLMs || pin.ExpiresUnixMs == 0 {
			return errors.New("invalid persisted online backup pin")
		}
		var id [BackupIDBytes]byte
		copy(id[:], pin.BackupID)
		if seen[id] {
			return errors.New("duplicate persisted online backup pin")
		}
		seen[id] = true
	}
	if err := t.backup.validateReaders(t.incarnation, highWater); err != nil {
		return err
	}
	for storeID := range t.backup.AppliedHolds {
		if t.stores[storeID] == nil {
			return errors.New("online backup hold references unknown Store")
		}
	}
	return nil
}

func (t *topology) hasExpiredBackupPins(nowUnixMs uint64) bool {
	if t == nil || t.backup == nil || nowUnixMs == 0 {
		return false
	}
	for _, r := range t.backup.Readers {
		if r.Lease.ExpiresUnixMs <= nowUnixMs {
			return true
		}
	}
	for _, pin := range t.backup.Pins {
		if pin.ExpiresUnixMs <= nowUnixMs {
			return true
		}
	}
	return false
}

func (t *topology) minActiveBackupTs(nowUnixMs uint64) uint64 {
	if t == nil || t.backup == nil {
		return 0
	}
	var floor uint64
	for _, r := range t.backup.Readers {
		if r.Lease.ExpiresUnixMs > nowUnixMs && (floor == 0 || r.Lease.ReadTs < floor) {
			floor = r.Lease.ReadTs
		}
	}
	for _, pin := range t.backup.Pins {
		if nowUnixMs > 0 && pin.ExpiresUnixMs <= nowUnixMs {
			continue
		}
		if floor == 0 || pin.BackupTs < floor {
			floor = pin.BackupTs
		}
	}
	return floor
}

func (t *topology) appliedBackupHold(storeID uint64) uint64 {
	if t == nil || t.backup == nil {
		return 0
	}
	return t.backup.AppliedHolds[storeID]
}

func (t *topology) recordAppliedBackupHold(storeID, holdTs uint64) {
	if t.appliedBackupHold(storeID) == holdTs {
		return
	}
	next := t.backup.clone()
	if holdTs == 0 {
		delete(next.AppliedHolds, storeID)
	} else {
		next.AppliedHolds[storeID] = holdTs
	}
	t.backup = next
}

func pinProto(incarnation []byte, pin *backupPin, nowUnixMs uint64) *cluster.OnlineBackupPin {
	var remaining uint64
	if pin.ExpiresUnixMs > nowUnixMs {
		remaining = pin.ExpiresUnixMs - nowUnixMs
	}
	return &cluster.OnlineBackupPin{
		BackupId:           bytes.Clone(pin.BackupID),
		BackupTs:           pin.BackupTs,
		TtlMs:              pin.TTLMs,
		ExpiresUnixMs:      pin.ExpiresUnixMs,
		LeaseRemainingMs:   remaining,
		ClusterIncarnation: bytes.Clone(incarnation),
	}
}

func reclaimExpiredSlice(pins []*backupPin, nowUnixMs uint64) ([]*backupPin, bool) {
	if nowUnixMs == 0 || len(pins) == 0 {
		return pins, false
	}
	var kept []*backupPin
	changed := false
	for _, pin := range pins {
		if pin.ExpiresUnixMs <= nowUnixMs {
			changed = true
			continue
		}
		kept = append(kept, pin)
	}
	return kept, changed
}

func (t *topology) applyBackup(input backupCommandInput, highWater uint64) (*topology, uint64, []byte, error) {
	if len(input.ClusterIncarnation) == 0 {
		out, err := topologyOutcome(nil, ErrInvalid)
		return t, highWater, out, err
	}
	if !bytes.Equal(t.incarnation, input.ClusterIncarnation) {
		out, err := topologyOutcome(nil, ErrIncarnation)
		return t, highWater, out, err
	}

	next := t.edit()
	state := next.backup.clone()
	var reclaimed bool
	state.Pins, reclaimed = reclaimExpiredSlice(state.Pins, input.NowUnixMs)
	count := len(state.Readers)
	state.Readers = slices.DeleteFunc(state.Readers, func(p readerPin) bool { return p.Lease.ExpiresUnixMs <= input.NowUnixMs })
	reclaimed = reclaimed || len(state.Readers) != count
	next.backup = state

	var response proto.Message
	var logicErr error
	nextHighWater := highWater

	switch input.Kind {
	case readerOpen, readerClose:
		response, nextHighWater, logicErr = state.changeReader(input, highWater)
	case backupKindBegin:
		if t.registry().Pending != nil {
			logicErr = ErrBusy
			break
		}
		if len(input.BackupID) != BackupIDBytes || input.TTLMs == 0 || input.TTLMs > MaxBackupTTLMs ||
			input.NowUnixMs == 0 || input.NowUnixMs > math.MaxUint64-input.TTLMs {
			logicErr = ErrInvalid
			break
		}
		var existing *backupPin
		for _, pin := range state.Pins {
			if bytes.Equal(pin.BackupID, input.BackupID) {
				existing = pin
				break
			}
		}
		if existing != nil {
			// A legacy pin at MaxUint64-1 cannot seed a format-6 restore.
			if input.RequireSuccessor && existing.BackupTs > MaxBackupTimestamp {
				logicErr = ErrExhausted
				break
			}
			response = &cluster.BeginOnlineBackupResponse{
				Pin: pinProto(t.incarnation, existing, input.NowUnixMs),
			}
			if !reclaimed {
				next = t
			}
			break
		}
		if len(state.Pins) >= MaxActiveBackupPins {
			logicErr = ErrBusy
			break
		}
		limit := uint64(math.MaxUint64 - 1)
		if input.RequireSuccessor {
			limit = MaxBackupTimestamp
		}
		if highWater >= limit {
			logicErr = ErrExhausted
			break
		}
		backupTs := highWater + 1
		nextHighWater = backupTs
		created := &backupPin{
			BackupID:      bytes.Clone(input.BackupID),
			BackupTs:      backupTs,
			TTLMs:         input.TTLMs,
			ExpiresUnixMs: input.NowUnixMs + input.TTLMs,
		}
		state.Pins = append(state.Pins, created)
		slices.SortFunc(state.Pins, func(a, b *backupPin) int { return bytes.Compare(a.BackupID, b.BackupID) })
		response = &cluster.BeginOnlineBackupResponse{
			Pin: pinProto(t.incarnation, created, input.NowUnixMs),
		}

	case backupKindRenew, backupKindRelease:
		renew := input.Kind == backupKindRenew
		if len(input.BackupID) != BackupIDBytes || input.ExpectedBackupTs == 0 || input.NowUnixMs == 0 ||
			renew && (input.TTLMs == 0 || input.TTLMs > MaxBackupTTLMs || input.NowUnixMs > math.MaxUint64-input.TTLMs) {
			logicErr = ErrInvalid
			break
		}
		// A delayed renewal or cleanup can arrive after the caller's ID
		// was reused. Compare the cut inside the same replicated transition.
		i := slices.IndexFunc(state.Pins, func(pin *backupPin) bool {
			return bytes.Equal(pin.BackupID, input.BackupID)
		})
		if i < 0 && renew || i >= 0 && state.Pins[i].BackupTs != input.ExpectedBackupTs {
			logicErr = ErrBackupPinExpired
			break
		}
		if renew {
			target := state.Pins[i]
			target.TTLMs = input.TTLMs
			target.ExpiresUnixMs = max(target.ExpiresUnixMs, input.NowUnixMs+input.TTLMs)
			response = &cluster.RenewOnlineBackupResponse{
				Pin: pinProto(t.incarnation, target, input.NowUnixMs),
			}
			break
		}
		if i >= 0 {
			state.Pins = slices.Delete(state.Pins, i, i+1)
		} else if !reclaimed {
			next = t
		}
		response = new(cluster.ReleaseOnlineBackupResponse)

	case backupKindReclaim:
		if input.NowUnixMs == 0 {
			logicErr = ErrInvalid
			break
		}
		if !reclaimed {
			next = t
		}
		response = new(cluster.ReleaseOnlineBackupResponse)

	default:
		return nil, 0, nil, errors.New("unsupported catalog backup command kind")
	}

	if logicErr != nil {
		if logicErr != ErrBackupPinExpired || !reclaimed {
			next = t
		}
		nextHighWater = highWater
	}
	outcome, err := topologyOutcome(response, logicErr)
	return next, nextHighWater, outcome, err
}

func makeBackupCommand(input backupCommandInput) ([]byte, error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	if len(raw)+1 >= maxTopologyCommand {
		return nil, ErrInvalid
	}
	return append([]byte{backupCommand}, raw...), nil
}

func BeginOnlineBackupCommand(req *cluster.BeginOnlineBackupRequest, nowUnixMs uint64) ([]byte, error) {
	if req == nil {
		return nil, ErrInvalid
	}
	return makeBackupCommand(backupCommandInput{
		Kind:               backupKindBegin,
		RequireSuccessor:   true,
		NowUnixMs:          nowUnixMs,
		ClusterIncarnation: req.ClusterIncarnation,
		BackupID:           req.BackupId,
		TTLMs:              req.TtlMs,
	})
}

func DecodeBeginOnlineBackup(raw []byte) (*cluster.BeginOnlineBackupResponse, error) {
	return decodeTopologyOutcome(raw, new(cluster.BeginOnlineBackupResponse))
}

func RenewOnlineBackupCommand(req *cluster.RenewOnlineBackupRequest, nowUnixMs uint64) ([]byte, error) {
	if req == nil {
		return nil, ErrInvalid
	}
	return makeBackupCommand(backupCommandInput{
		Kind:               backupKindRenew,
		NowUnixMs:          nowUnixMs,
		ClusterIncarnation: req.ClusterIncarnation,
		BackupID:           req.BackupId,
		ExpectedBackupTs:   req.ExpectedBackupTs,
		TTLMs:              req.TtlMs,
	})
}

func DecodeRenewOnlineBackup(raw []byte) (*cluster.RenewOnlineBackupResponse, error) {
	return decodeTopologyOutcome(raw, new(cluster.RenewOnlineBackupResponse))
}

func ReleaseOnlineBackupCommand(req *cluster.ReleaseOnlineBackupRequest, nowUnixMs uint64) ([]byte, error) {
	if req == nil {
		return nil, ErrInvalid
	}
	return makeBackupCommand(backupCommandInput{
		Kind:               backupKindRelease,
		NowUnixMs:          nowUnixMs,
		ClusterIncarnation: req.ClusterIncarnation,
		BackupID:           req.BackupId,
		ExpectedBackupTs:   req.ExpectedBackupTs,
	})
}

func DecodeReleaseOnlineBackup(raw []byte) (*cluster.ReleaseOnlineBackupResponse, error) {
	return decodeTopologyOutcome(raw, new(cluster.ReleaseOnlineBackupResponse))
}

func ReclaimExpiredBackupsCommand(incarnation []byte, nowUnixMs uint64) ([]byte, error) {
	return makeBackupCommand(backupCommandInput{
		Kind:               backupKindReclaim,
		NowUnixMs:          nowUnixMs,
		ClusterIncarnation: incarnation,
	})
}

func DecodeReclaimExpiredBackups(raw []byte) error {
	_, err := decodeTopologyOutcome(raw, new(cluster.ReleaseOnlineBackupResponse))
	return err
}

func (c *Machine) HasExpiredBackupPins(nowUnixMs uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.topology.hasExpiredBackupPins(nowUnixMs)
}

func (c *Machine) MinActiveBackupTs(nowUnixMs uint64) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.topology.minActiveBackupTs(nowUnixMs)
}

func (c *Machine) AppliedBackupHoldChanged(storeID, holdTs uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.topology.appliedBackupHold(storeID) != holdTs
}

func (c *Machine) OnlineBackupStatus(incarnation, backupID []byte, nowUnixMs uint64) (*cluster.GetOnlineBackupResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topology == nil {
		return nil, ErrInvalid
	}
	if len(backupID) != 0 && len(backupID) != BackupIDBytes {
		return nil, ErrInvalid
	}
	if len(incarnation) != 0 && !bytes.Equal(c.topology.incarnation, incarnation) {
		return nil, ErrIncarnation
	}
	resp := &cluster.GetOnlineBackupResponse{
		ClusterIncarnation: bytes.Clone(c.topology.incarnation),
		MinActiveBackupTs:  c.topology.minActiveBackupTs(nowUnixMs),
	}
	if c.topology.backup == nil {
		return resp, nil
	}
	for _, pin := range c.topology.backup.Pins {
		if nowUnixMs > 0 && pin.ExpiresUnixMs <= nowUnixMs {
			continue
		}
		if len(backupID) != 0 && !bytes.Equal(pin.BackupID, backupID) {
			continue
		}
		resp.ActivePins = append(resp.ActivePins, pinProto(c.topology.incarnation, pin, nowUnixMs))
	}
	return resp, nil
}

func settledTopology(ctx context.Context, topology *topology, applied uint64) error {
	if topology == nil || applied == 0 {
		return errors.New("catalog is not initialized")
	}
	for _, op := range topology.operations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if op.topologyActive() {
			return errors.New("catalog still has unfinished topology work")
		}
	}
	return nil
}

// InspectionRoutes returns the complete map from one immutable catalog state.
func (c *Machine) InspectionRoutes(ctx context.Context, maxBytes int) ([]byte, []*cluster.ShardRoute, error) {
	c.mu.Lock()
	topology, applied := c.topology, c.applied
	c.mu.Unlock()
	if err := settledTopology(ctx, topology, applied); err != nil {
		return nil, nil, err
	}
	var routes []*cluster.ShardRoute
	for _, route := range topology.ordered {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		maxBytes -= proto.Size(route)
		if maxBytes < 0 {
			return nil, nil, errors.New("catalog range map exceeds inspection limit")
		}
		copy := proto.CloneOf(route)
		copy.LeaderReplicaId = 0
		routes = append(routes, copy)
	}
	return bytes.Clone(topology.incarnation), routes, nil
}

// BootstrapTimestamp seeds a fresh catalog Raft group above the backup cut.
// Index and election state start over in the new incarnation.
func (c *Machine) BootstrapTimestamp(floor uint64) error {
	return c.BootstrapCut(floor, nil)
}

// BootstrapCut persists the committed Topic decisions and the timestamp
// fence together. Keep the new cluster incarnation from BootstrapTopology.
func (c *Machine) BootstrapCut(floor uint64, topics *messaging.Registry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applied != 0 || c.topology == nil || (c.timestampHighWater != 0 && c.timestampHighWater != floor) {
		return errors.New("timestamp floor requires a fresh catalog")
	}
	next := *c.topology
	if topics != nil && (topics.Pending != nil || topics.Decision != "" || c.policy.Fork().Install(topics) != nil) {
		return ErrInvalid
	}
	if next.topics != nil {
		before, _ := json.Marshal(next.topics)
		after, _ := json.Marshal(topics)
		if !bytes.Equal(before, after) {
			return ErrInvalid
		}
	}
	next.topics = topics
	if floor != 0 {
		next.phase = &phaseSeal{PhaseFloor: PhaseFloor{Through: floor, Certified: floor}}
	}
	return c.persist(0, floor, 0, nil, &next, false)
}
