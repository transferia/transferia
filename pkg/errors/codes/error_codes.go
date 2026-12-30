package codes

import (
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/errors/coded"
)

var (

	// generic
	DatabaseAccessDenied     = coded.Register("generic", "database_access_denied").SetFault(coded.User)
	Dial                     = coded.Register("generic", "dial_error")
	GenericNoPKey            = coded.Register("generic", "no_primary_key").SetFault(coded.User)
	InvalidCredential        = coded.Register("generic", "invalid_credentials").SetFault(coded.User)
	MissingData              = coded.Register("generic", "missing_data")
	NetworkUnreachable       = coded.Register("generic", "network", "unreachable")
	UnknownCluster           = coded.Register("generic", "unknown_cluster")
	InvalidObjectIdentifier  = coded.Register("generic", "invalid_object_identifier")
	NoTablesFound            = coded.Register("generic", "no_tables_found")
	FilteredObjectNotFound   = coded.Register("generic", "filtered_object_not_found").SetFault(coded.User)
	ShardedTransferTmpPolicy = coded.Register("generic", "sharded_transfer_tmp_policy")

	// check endpoint
	CheckEndpointNotSupported = coded.Register("check_endpoint", "not_supported")

	// airbyte
	AirbyteConnectionFailed = coded.Register("airbyte", "connection_failed")

	// iceberg
	IcebergConfig                     = coded.Register("iceberg", "config")
	IcebergCatalog                    = coded.Register("iceberg", "catalog")
	IcebergCatalogUnparseableResponse = coded.Register("iceberg", "catalog_unparseable_response")
	IcebergCatalogUnavailable         = coded.Register("iceberg", "catalog_unavailable")
	IcebergCatalogAccessDenied        = coded.Register("iceberg", "catalog_access_denied").SetFault(coded.User)
	IcebergCredentials                = coded.Register("iceberg", "credentials")
	IcebergNamespace                  = coded.Register("iceberg", "namespace")
	IcebergNamespaceNotFound          = coded.Register("iceberg", "namespace_not_found")
	IcebergTable                      = coded.Register("iceberg", "table")
	IcebergTableNotFound              = coded.Register("iceberg", "table_not_found")
	IcebergSchema                     = coded.Register("iceberg", "schema")
	IcebergSchemaMismatch             = coded.Register("iceberg", "schema_mismatch")
	IcebergPartitionUnsupported       = coded.Register("iceberg", "partition_unsupported")
	IcebergData                       = coded.Register("iceberg", "data")
	IcebergCommit                     = coded.Register("iceberg", "commit")
	IcebergCommitConflict             = coded.Register("iceberg", "commit_conflict")
	IcebergCommitStateUnknown         = coded.Register("iceberg", "commit_state_unknown")
	IcebergCleanup                    = coded.Register("iceberg", "cleanup")

	// data
	DataOutOfRange        = coded.Register("data", "out_of_range")
	UnsupportedConversion = coded.Register("data", "unsupported_type_conversion")
	DataValueError        = coded.Register("data", "value_error")

	// mysql
	MySQLDNSResolutionFailed       = coded.Register("mysql", "dns_resolution_failed")
	MySQLUnknownDatabase           = coded.Register("mysql", "unknown_database").SetFault(coded.User)
	MySQLDecimalNotAllowed         = coded.Register("mysql", "decimal_not_allowed")
	MySQLIncorrectSyntax           = coded.Register("mysql", "incorrect_syntax")
	MySQLBinlogFirstFileMissing    = coded.Register("mysql", "binlog_first_file_missing")
	MySQLBinlogTransactionTooLarge = coded.Register("mysql", "binlog_tx_too_large")
	MySQLSourceIsNotMaster         = coded.Register("mysql", "source_is_not_master")
	MySQLDeadlock                  = coded.Register("mysql", "deadlock")

	// opensearch
	OpenSearchInvalidDocumentKeys      = coded.Register("opensearch", "invalid_document_keys")
	OpenSearchMapperParsingException   = coded.Register("opensearch", "mapper_parsing_exception")
	OpenSearchSSLRequired              = coded.Register("opensearch", "ssl_required")
	OpenSearchTotalFieldsLimitExceeded = coded.Register("opensearch", "total_fields_limit_exceeded")

	// postgres
	PostgresAllHostsUnavailable             = coded.Register("postgres", "all_hosts_unavailable")
	PostgresConnectionLimitTooLow           = coded.Register("postgres", "connection_limit_too_low").SetFault(coded.User)
	PostgresDatabaseNotFound                = coded.Register("postgres", "database_not_found").SetFault(coded.User)
	PostgresDDLApplyFailed                  = coded.Register("postgres", "ddl_apply_failed")
	PostgresDDLPermissionDenied             = coded.Register("postgres", "ddl_permission_denied").SetFault(coded.User)
	PostgresDDLUndefinedObject              = coded.Register("postgres", "ddl_undefined_object")
	PostgresDDLLockTimeout                  = coded.Register("postgres", "ddl_lock_timeout")
	PostgresDropTableWithDependencies       = coded.Register("postgres", "drop_table_with_dependencies")
	PostgresDNSResolutionFailed             = coded.Register("postgres", "dns_resolution_failed")
	PostgresDuplicateKeyViolation           = coded.Register("postgres", "duplicate_key_violation")
	PostgresGeneratedColumnWriteAttempt     = coded.Register("postgres", "generated_column_write_attempt")
	PostgresInvalidSnapshot                 = coded.Register("postgres", "invalid_snapshot_identifier")
	PostgresLockTimeout                     = coded.Register("postgres", "lock_timeout")
	PostgresKeeperLockLost                  = coded.Register("postgres", "keeper_lock_lost")
	PostgresMasterUnavailable               = coded.Register("postgres", "master_unavailable")
	PostgresNoPrimaryKeyCode                = coded.Register("postgres", "no_primary_key").SetFault(coded.User)
	PostgresObjectInUse                     = coded.Register("postgres", "object_in_use")
	PostgresOutputPluginNotAllowed          = coded.Register("postgres", "output_plugin_not_allowed")
	PostgresReplicationConnectionNotAllowed = coded.Register("postgres", "replication_connection_not_allowed")
	PostgresReplicationSlotInvalidated      = coded.Register("postgres", "replication_slot_invalidated")
	PostgresReplicationSlotsInUse           = coded.Register("postgres", "replication_slots_in_use")
	PostgresReplicationSlotNotExist         = coded.Register("postgres", "replication_slot_not_exist")
	PostgresReplicationSlotNotExistNoTmAux  = coded.Register("postgres", "replication_slot_not_exist_no_tm_aux")
	PostgresReplicationSlotCreateFailed     = coded.Register("postgres", "replication_slot_create_failed")
	PostgresSchemaDoesNotExist              = coded.Register("postgres", "schema_does_not_exist")
	PostgresSessionDurationTimeout          = coded.Register("postgres", "session_duration_timeout")
	PostgresSlotByteLagExceedsLimit         = coded.Register("postgres", "slot_byte_lag_exceeds_limit")
	PostgresSSLVerifyFailed                 = coded.Register("postgres", "ssl_verify_failed")
	PostgresTooManyConnections              = coded.Register("postgres", "too_many_connections")
	PostgresUndefinedFunction               = coded.Register("postgres", "undefined_function")
	PostgresWalSegmentRemoved               = coded.Register("postgres", "wal_segment_removed")
	PostgresWal2JSONParseFailed             = coded.Register("postgres", "wal2json_parse_failed")
	PostgresTableSchemaUnavailable          = coded.Register("postgres", "table_schema_unavailable")
	PostgresPgDumpPermissionDenied          = coded.Register("postgres", "pg_dump_permission_denied").SetFault(coded.User)
	PostgresKeeperPermissionDenied          = coded.Register("postgres", "keeper_permission_denied").SetFault(coded.User)
	PostgresReplicationSlotPermissionDenied = coded.Register("postgres", "replication_slot_permission_denied").
						SetFault(coded.User)

	// runtime
	RuntimePodRestart        = coded.Register("runtime", "pod_restart").SetFault(coded.Service)
	RuntimeMainWorkerRestart = coded.Register("runtime", "main_worker_restart").SetFault(coded.Service)

	// scheduler
	TooLongScheduledTask = coded.Register("scheduler", "too_long_scheduled_task")
	CannotScheduleTask   = coded.Register("scheduler", "cannot_schedule_task")
	MissedCronWindow     = coded.Register("scheduler", "missed_cron_window")

	// transformer
	FilterColumnsEmpty = coded.Register("transformer", "filter_columns_empty").SetFault(coded.User)

	// ycdbaas
	YcDBAASNoAliveHosts      = coded.Register("ycdbaas", "no_alive_hosts")
	YcDBAASClusterNotFound   = coded.Register("ycdbaas", "cluster_not_found").SetFault(coded.User)
	MDBNotFound              = coded.Register("mdb", "not_found")
	MDBEndpointNetworkFailed = coded.Register("mdb", "endpoint_network_failed")
	// onprem
	OnPremEndpointNetworkFailed = coded.Register("onprem", "endpoint_network_failed")

	// ydb
	YDBNotFound                   = coded.Register("ydb", "not_found")
	YDBDatabaseNotFound           = coded.Register("ydb", "database_not_found").SetFault(coded.User)
	YDBChangeFeedNotFound         = coded.Register("ydb", "changefeed_not_found").SetFault(coded.User)
	YDBChangeFeedModeIncompatible = coded.Register("ydb", "changefeed_mode_incompatible").SetFault(coded.User)
	YDBOverloaded                 = coded.Register("ydb", "overloaded")
	YDBAccessDenied               = coded.Register("ydb", "access_denied").SetFault(coded.User)
	YDBUnavailable                = coded.Register("ydb", "unavailable")
	YDBConnectionFailed           = coded.Register("ydb", "connection_failed")

	// ytsaurus
	YTSaurusNotFound               = coded.Register("yt", "not_found")
	YTInvalidTableCompressionCodec = coded.Register("yt", "invalid_table_compression_codec")
	YTInvalidTableErasureCodec     = coded.Register("yt", "invalid_table_erasure_codec")
	YTTableNameCollision           = coded.Register("yt", "table_name_collision")
	YTValueSizeLimitExceeded       = coded.Register("yt", "value_size_limit_exceeded")
	YTTooManyOperations            = coded.Register("yt", "too_many_operations")
	YTAccountLimitExceeded         = coded.Register("yt", "account_limit_exceeded").SetFault(coded.User)
	YTAccessDenied                 = coded.Register("yt", "access_denied").SetFault(coded.User)
	YTLockConflict                 = coded.Register("yt", "lock_conflict")
	YTPathNotFound                 = coded.Register("yt", "path_not_found")
	YTUnavailable                  = coded.Register("yt", "unavailable")
	YTIncompatibleSchema           = coded.Register("yt", "incompatible_schema")

	// greenplum
	GreenplumExternalUrlsExceedSegments = coded.Register("greenplum", "external_urls_exceed_segments")
	GreenplumClusterUnavailable         = coded.Register("greenplum", "cluster_unavailable")

	// connman
	ConnmanPermissionDenied = coded.Register("connman", "permission_denied")

	// topics (Logbroker / YDS sources)
	TopicsOffsetRewind    = coded.Register("topics", "offset_rewind")
	TopicsReadRuleMissing = coded.Register("topics", "read_rule_missing").SetFault(coded.User)

	// clickhouse
	ClickHouseToastUpdate               = coded.Register("ch", "update_toast_error")
	ClickHouseClusterStopped            = coded.Register("ch", "cluster_stopped").SetFault(coded.User)
	ClickHouseSSLRequired               = coded.Register("ch", "ssl_required")
	ClickHouseInvalidDatabaseName       = coded.Register("ch", "invalid_database_name")
	ClickHouseDistributedDDLUnavailable = coded.Register("ch", "distributed_ddl_unavailable")
	ClickHouseUnknownEnumElement        = coded.Register("ch", "unknown_enum_element").SetFault(coded.User)
	ClickHouseJSONObjectTooLarge        = coded.Register("ch", "json_object_too_large").SetFault(coded.User)
	ClickHouseNegativeUnsignedValue     = coded.Register("ch", "negative_unsigned_value").SetFault(coded.User)

	// metrika
	MetrikaPaymentRequired = coded.Register("metrika", "payment_required")

	// mongo
	MongoBSONObjectTooLarge             = coded.Register("mongo", "bson_object_too_large")
	MongoCollectionKeyTooLarge          = coded.Register("mongo", "collection_key_too_large")
	MongoServerSelectionFailed          = coded.Register("mongo", "server_selection_failed")
	MongoChangeStreamHistoryLost        = coded.Register("mongo", "change_stream_history_lost")
	MongoInvalidDeprecatedBinarySubtype = coded.Register("mongo", "invalid_deprecated_binary_subtype")
	MongoDNSResolutionFailed            = coded.Register("mongo", "dns_resolution_failed")
	MongoNonShardable                   = coded.Register("mongo", "non_shardable")

	// yc
	YCTopologyNoCommonZone                = coded.Register("yc", "topology_no_common_zone")
	YCTopologySubnetAddressSpaceCollision = coded.Register("yc", "subnet_address_space_collision")
	YCSecurityGroupsDoNotMatch            = coded.Register("yc", "subnet_security_groups_do_not_match").
						SetFault(coded.User)

	// YT runtime
	YTRuntimeGenericError          = coded.Register("yt_runtime", "generic_error")
	YTRuntimeOOMKilled             = coded.Register("yt_runtime", "oom_killed")
	YTRuntimeProcessExitedWithCode = coded.Register("yt_runtime", "process_exited_with_code")
	YTRuntimeJobsFailed            = coded.Register("yt_runtime", "jobs_failed")
	YTRuntimeTooManyOperations     = coded.Register("yt_runtime", "too_many_operations")
	YTRuntimeAuthorizationError    = coded.Register("yt_runtime", "authorization_error")

	// unspecified
	Unspecified = coded.Register("unspecified")
)

// IsMDBClusterNotFound recognizes the MDB error codes historically treated as a
// missing cluster, including UnknownCluster (which may also mean access denied).
func IsMDBClusterNotFound(err error) bool {
	var codedError coded.CodedError
	if !xerrors.As(err, &codedError) {
		return false
	}
	switch codedError.Code() {
	case UnknownCluster, MDBNotFound, YcDBAASClusterNotFound:
		return true
	default:
		return false
	}
}
