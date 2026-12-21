package changeitem

type QueueMessageMeta struct {
	TopicName    string
	PartitionNum int

	// kafka - offset is 'long' (signed int64) - https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/_site/api/Confluent.Kafka.Offset.html
	// yds - offset is uint64
	Offset uint64
	Index  int

	// PostgreSQL PartitionSource uses Offset/Index for the transaction position
	// and keeps the legacy WAL position here for checkpoint compatibility.
	SourcePositionV2 *QueuePosition
}

type QueuePosition struct {
	Offset uint64 `json:"offset"`
	Index  int    `json:"index"`
}
