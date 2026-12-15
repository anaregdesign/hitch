package mvcc

var RecordFamilies = [...]string{
	"version", "index", "intent", "primary", "decided", "resolved", "recovery_work", "metadata",
	"topic", "outbox", "outbox_reservation", "messaging_history",
	"topic_event", "outbox_event", "group_position", "producer_progress",
}

type FamilyUsage struct {
	Records uint64
	Bytes   uint64
}

type FamilySample struct {
	Applied uint64
	Usage   [len(RecordFamilies)]FamilyUsage
}

func (s *FamilySample) add(key, value []byte) {
	var family int
	switch key[0] {
	case versionFamily:
		family = 0
	case indexFamily:
		family = 1
	case intentFamily:
		family = 2
	case primaryFamily:
		family = 3
	case decidedFamily:
		family = 4
	case resolvedFamily:
		family = 5
	case workFamily:
		family = 6
	case topicFamily:
		family = 8
	case outboxFamily:
		family = 9
	case reservedFamily:
		family = 10
	case priorTopicFamily, priorOutboxFamily:
		family = 11
	case topicEventFamily:
		family = 12
	case outboxEventFamily:
		family = 13
	case groupFamily:
		family = 14
	case producerFamily:
		family = 15
	default:
		family = 7
	}
	s.Usage[family].Records++
	s.Usage[family].Bytes += uint64(8 + len(key) + len(value))
}
