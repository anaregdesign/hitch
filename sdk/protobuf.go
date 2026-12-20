package sdk

import (
	admin "github.com/anaregdesign/hitch/pb/hitch/admin/v1"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
	kv "github.com/anaregdesign/hitch/pb/hitch/kv/v1"
)

// KV reads, including reads through a Snapshot.
type (
	KeyRange         = kv.KeyRange
	Record           = kv.Record
	GetRequest       = kv.GetRequest
	GetResponse      = kv.GetResponse
	BatchGetRequest  = kv.BatchGetRequest
	BatchGetResponse = kv.BatchGetResponse
	BatchGetResult   = kv.BatchGetResult
	ScanRequest      = kv.ScanRequest
	ScanResponse     = kv.ScanResponse
)

// Atomic writes, publications and conditional results. The concrete oneof
// types can be used both in literals and in type switches.
type (
	ApplyRequest                  = kv.ApplyRequest
	Check                         = kv.Check
	Check_Existence               = kv.Check_Existence
	Check_Revision                = kv.Check_Revision
	Existence                     = kv.Existence
	Mutation                      = kv.Mutation
	Mutation_PutValue             = kv.Mutation_PutValue
	Mutation_Delete               = kv.Mutation_Delete
	Mutation_PublishOnly          = kv.Mutation_PublishOnly
	Delete                        = kv.Delete
	PublishOnly                   = kv.PublishOnly
	Publication                   = kv.Publication
	ApplyResponse                 = kv.ApplyResponse
	ApplyResponse_Applied         = kv.ApplyResponse_Applied
	ApplyResponse_ConditionFailed = kv.ApplyResponse_ConditionFailed
	Applied                       = kv.Applied
	ConditionFailed               = kv.ConditionFailed
)

const (
	Existence_EXISTENCE_UNSPECIFIED = kv.Existence_EXISTENCE_UNSPECIFIED
	Existence_EXISTENCE_ABSENT      = kv.Existence_EXISTENCE_ABSENT
	Existence_EXISTENCE_PRESENT     = kv.Existence_EXISTENCE_PRESENT
)

// KV error details carried by Connect and reported by RPCError.
type (
	ErrorDetail = kv.ErrorDetail
	ErrorReason = kv.ErrorReason
)

const (
	ErrorReason_ERROR_REASON_UNSPECIFIED          = kv.ErrorReason_ERROR_REASON_UNSPECIFIED
	ErrorReason_ERROR_REASON_UNKNOWN_COMMIT       = kv.ErrorReason_ERROR_REASON_UNKNOWN_COMMIT
	ErrorReason_ERROR_REASON_READ_VIEW_CHANGED    = kv.ErrorReason_ERROR_REASON_READ_VIEW_CHANGED
	ErrorReason_ERROR_REASON_CROSS_SHARD          = kv.ErrorReason_ERROR_REASON_CROSS_SHARD
	ErrorReason_ERROR_REASON_INVALID_CURSOR       = kv.ErrorReason_ERROR_REASON_INVALID_CURSOR
	ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT = kv.ErrorReason_ERROR_REASON_TRANSACTION_CONFLICT
	ErrorReason_ERROR_REASON_OPERATION_EXPIRED    = kv.ErrorReason_ERROR_REASON_OPERATION_EXPIRED
	ErrorReason_ERROR_REASON_SNAPSHOT_EXPIRED     = kv.ErrorReason_ERROR_REASON_SNAPSHOT_EXPIRED
)

// Delivery, inspection and administration of a subscription. The SDK
// supplies the routing target on Control requests.
type (
	ClusterTopicPartition            = cluster.TopicPartition
	ClusterTopicEvent                = cluster.TopicEvent
	ClusterNackResponse              = cluster.NackResponse
	ClusterInspectResponse           = cluster.InspectResponse
	ClusterSubscriptionPolicy        = cluster.SubscriptionPolicy
	ClusterEventKind                 = cluster.EventKind
	ClusterAssignment                = cluster.Assignment
	ClusterControlAudit              = cluster.ControlAudit
	ClusterDeadLetter                = cluster.DeadLetter
	ClusterControlAction             = cluster.ControlAction
	ClusterControlRequest            = admin.ControlRequest
	ClusterControlRequest_Offset     = admin.ControlRequest_Offset
	ClusterControlRequest_UnixMillis = admin.ControlRequest_UnixMillis
	ClusterControlRequest_Latest     = admin.ControlRequest_Latest
	ClusterControlRequest_Earliest   = admin.ControlRequest_Earliest
	ClusterControlResponse           = cluster.ControlResponse
)

const (
	ClusterEventKind_EVENT_KIND_UNSPECIFIED = cluster.EventKind_EVENT_KIND_UNSPECIFIED
	ClusterEventKind_EVENT_KIND_PUBLICATION = cluster.EventKind_EVENT_KIND_PUBLICATION
	ClusterEventKind_EVENT_KIND_PUT         = cluster.EventKind_EVENT_KIND_PUT
	ClusterEventKind_EVENT_KIND_DELETE      = cluster.EventKind_EVENT_KIND_DELETE
)

const (
	ClusterControlAction_CONTROL_ACTION_UNSPECIFIED         = cluster.ControlAction_CONTROL_ACTION_UNSPECIFIED
	ClusterControlAction_CONTROL_ACTION_CREATE              = cluster.ControlAction_CONTROL_ACTION_CREATE
	ClusterControlAction_CONTROL_ACTION_UPDATE              = cluster.ControlAction_CONTROL_ACTION_UPDATE
	ClusterControlAction_CONTROL_ACTION_DELETE              = cluster.ControlAction_CONTROL_ACTION_DELETE
	ClusterControlAction_CONTROL_ACTION_SEEK                = cluster.ControlAction_CONTROL_ACTION_SEEK
	ClusterControlAction_CONTROL_ACTION_ASSIGN              = cluster.ControlAction_CONTROL_ACTION_ASSIGN
	ClusterControlAction_CONTROL_ACTION_RELEASE_DEAD_LETTER = cluster.ControlAction_CONTROL_ACTION_RELEASE_DEAD_LETTER
)
