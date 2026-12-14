package contract

import (
	"encoding/binary"
	cluster "github.com/anaregdesign/hitch/pb/hitch/cluster/v1"
)

// TopicAnchor is the routing key of a private Topic partition. Its bytes
// are never appended to a user key or exposed as public KV records.
func TopicAnchor(topic *cluster.TopicPartition) []byte {
	return binary.BigEndian.AppendUint32(append([]byte{0}, topic.GetTopicId()...), topic.GetPartition())
}
