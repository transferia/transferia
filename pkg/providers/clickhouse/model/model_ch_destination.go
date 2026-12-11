package model

import (
	"context"
	_ "embed"
	"fmt"
	"net/url"
	"strings"
	"time"

	clickhouse_go "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/blang/semver/v4"
	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	conn_clickhouse "github.com/transferia/transferia/pkg/connection/clickhouse"
	"github.com/transferia/transferia/pkg/middlewares/synchronizer/bufferer"
	"go.uber.org/zap/zapcore"
	"go.ytsaurus.tech/library/go/core/log"
)

var (
	// the oldest version found with the existing insert_null_as_default_ setting
	InsertNullAsDefaultExistedVersion = semver.MustParse("21.7.11")
	//go:embed doc_destination_usage.md
	destinationUsage []byte
	//go:embed doc_destination_example.yaml
	destinationExample []byte
)

type ClickHouseColumnValueToShardName struct {
	ColumnValue string
	ShardName   string
}

var (
	_ model.Destination          = (*ChDestination)(nil)
	_ model.Describable          = (*ChDestination)(nil)
	_ model.WithConnectionID     = (*ChDestination)(nil)
	_ model.AlterableDestination = (*ChDestination)(nil)
)

// ChDestination - see description of fields in sink_params.go
type ChDestination struct {
	// ChSinkServerParams
	MdbClusterID              string `json:"Cluster" log:"true"`
	ChClusterName             string `log:"true"` // Name of the ClickHouse cluster to which data will be transfered. For Managed ClickHouse that is name of ShardGroup. Other clusters would be ignored.
	User                      string `log:"true"`
	Password                  model.SecretString
	Database                  string `log:"true"`
	Partition                 string `log:"true"`
	SSLEnabled                bool   `log:"true"`
	HTTPPort                  int    `log:"true"`
	NativePort                int    `log:"true"`
	TTL                       string `log:"true"`
	InferSchema               bool   `log:"true"`
	ConnectionID              string `log:"true"`
	IsSchemaMigrationDisabled bool   `log:"true"`
	// ForceJSONMode forces JSON protocol at sink:
	// - allows upload records without 'required'-fields, clickhouse fills them via defaults.
	//         BUT IF THEY ARE 'REQUIRED' - WHAT THE POINT?
	// - allows new data types
	// - allows composite data types
	// - allows schemas with expressions & defaults
	// - allows handle some 'alias'
	// - json-protocol is slower than native
	//
	// JSON protocol implementation currently only supports InsertKind items.
	// This option used to be public.
	ForceJSONMode           bool `json:"ForceHTTP" log:"true"`
	ProtocolUnspecified     bool `log:"true"` // Denotes that the original proto configuration does not specify the protocol
	AnyAsString             bool `log:"true"`
	SystemColumnsFirst      bool `log:"true"`
	IsUpdateable            bool `log:"true"`
	UpsertAbsentToastedRows bool `log:"true"`
	// ExactlyOnceSnapshot stages and verifies complete snapshots before publishing them.
	// Homogeneous ClickHouse transfers keep their existing abstract2 path.
	// Replication continues to use the ordinary sink. Disabled by default.
	// The transfer label dt-ch-exactly-once-snapshot overrides this setting.
	ExactlyOnceSnapshot bool `log:"true"`

	// Insert settings
	InsertParams InsertParams `log:"true"`

	// AltHosts
	Hosts []string `log:"true"`

	// ChSinkShardParams
	UseSchemaInTableName bool            `log:"true"`
	ShardCol             string          `log:"true"`
	Interval             time.Duration   `log:"true"`
	AltNamesList         []model.AltName `log:"true"`

	// ChSinkParams
	ShardByTransferID          bool                               `log:"true"`
	ShardByRoundRobin          bool                               `log:"true"`
	Rotation                   *model.RotatorConfig               `log:"true"`
	ShardsList                 []ClickHouseShard                  `log:"true"`
	ColumnValueToShardNameList []ClickHouseColumnValueToShardName `log:"true"`

	// fields used only in wrapper-over-sink
	TransformerConfig  map[string]string `log:"true"`
	SubNetworkID       string            `log:"true"`
	SecurityGroupIDs   []string          `log:"true"`
	Cleanup            model.CleanupType `log:"true"`
	PemFileContent     string            // timmyb32r: this field is not used in sinker! It seems we are not able to transfer into on-premise ch with cert
	InflightBuffer     int               `log:"true"` // deprecated: use BufferTriggingSize instead. Items' count triggering a buffer flush
	BufferTriggingSize uint64            `log:"true"`
	RootCACertPaths    []string
	UserEnabledTls     *bool // tls config set by user explicitly
}

type InsertParams struct {
	MaterializedViewsIgnoreErrors     bool
	UnlimitedPartitionsPerInsertBlock bool // UnlimitedPartitionsPerInsertBlock removes the server-side max_partitions_per_insert_block limit.
}

func (p InsertParams) AsQueryPart() string {
	var settings []string
	if p.MaterializedViewsIgnoreErrors {
		settings = append(settings, "materialized_views_ignore_errors = '1'")
	}
	if len(settings) > 0 {
		return fmt.Sprintf("SETTINGS %s", strings.Join(settings, ","))
	}
	return ""
}

// AsURLParams returns insert settings to be passed as HTTP URL parameters. The SETTINGS clause inside an INSERT query
// is rejected with a syntax error by older ClickHouse servers, while URL parameters are supported by every version.
func (p InsertParams) AsURLParams() url.Values {
	res := url.Values{}
	if p.UnlimitedPartitionsPerInsertBlock {
		res.Set("max_partitions_per_insert_block", "0")
	}
	return res
}

func (p InsertParams) ToQueryOption(version semver.Version) clickhouse_go.QueryOption {
	settings := make(clickhouse_go.Settings)
	if p.MaterializedViewsIgnoreErrors {
		settings["materialized_views_ignore_errors"] = "1"
	}
	if p.UnlimitedPartitionsPerInsertBlock {
		settings["max_partitions_per_insert_block"] = "0"
	}
	// to fill column by default value if value unknown
	if version.GTE(InsertNullAsDefaultExistedVersion) {
		settings["insert_null_as_default"] = "1"
	}
	return clickhouse_go.WithSettings(settings)
}

func (d *ChDestination) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	return logger.MarshalSanitizedObject(d, enc)
}

func (d *ChDestination) IsAlterable() {}

func (d *ChDestination) Describe() model.Doc {
	return model.Doc{
		Usage:   string(destinationUsage),
		Example: string(destinationExample),
	}
}

func (d *ChDestination) MDBClusterID() string {
	return d.MdbClusterID
}

func (d *ChDestination) ClusterID() string {
	return d.MdbClusterID
}

func (d *ChDestination) Transformer() map[string]string {
	return d.TransformerConfig
}

func (d *ChDestination) BuildTransformationRuntimeOpts(replicationStage bool) abstract.TransformationRuntimeOpts {
	var runtime abstract.TransformationRuntimeOpts
	runtime.ExactlyOnceSnapshot = !replicationStage && d.ExactlyOnceSnapshot
	return runtime
}

func (d *ChDestination) CleanupMode() model.CleanupType {
	return d.Cleanup
}

func (d *ChDestination) WithDefaults() {
	if d.Interval == 0 {
		d.Interval = time.Second
	}
	if d.Cleanup == "" {
		d.Cleanup = model.Drop
	}
	if d.NativePort == 0 {
		d.NativePort = 9440
	}
	if d.HTTPPort == 0 {
		d.HTTPPort = 8443
	}

	if d.BufferTriggingSize == 0 {
		d.BufferTriggingSize = BufferTriggingSizeDefault
	}
}

func (d *ChDestination) BuffererConfig() *bufferer.BuffererConfig {
	return &bufferer.BuffererConfig{
		TriggingCount:    d.InflightBuffer,
		TriggingSize:     d.BufferTriggingSize,
		TriggingInterval: d.Interval,
	}
}

func (ChDestination) IsDestination() {}

func (d *ChDestination) GetProviderType() abstract.ProviderType {
	return "ch"
}

func (d *ChDestination) Shards() map[string][]string {
	shardsMap := map[string][]string{}
	for _, shard := range d.ShardsList {
		shardsMap[shard.Name] = shard.Hosts
	}
	return shardsMap
}

func (d *ChDestination) Validate() error {
	d.Rotation = d.Rotation.NilWorkaround()
	if err := d.Rotation.Validate(); err != nil {
		return err
	}
	if len(d.ColumnValueToShardNameList) > 0 && len(d.ShardsList) > 0 {
		shards := d.Shards()
		for _, columnValueToShardName := range d.ColumnValueToShardNameList {
			if _, ok := shards[columnValueToShardName.ShardName]; !ok {
				return xerrors.Errorf("Invalid shard name for value mapping: %s -> %s: no such shard",
					columnValueToShardName.ColumnValue, columnValueToShardName.ShardName)
			}
		}
	}
	if err := d.ValidateExactlyOnceAltNames(); err != nil {
		return xerrors.Errorf("invalid ClickHouse destination: %w", err)
	}
	return nil
}

func (d *ChDestination) ValidateExactlyOnceAltNames() error {
	if !d.ExactlyOnceSnapshot {
		return nil
	}
	// Tables uses the last entry when the same source name appears more than once.
	aliasesBySource := make(map[string]string, len(d.AltNamesList))
	for _, alias := range d.AltNamesList {
		aliasesBySource[alias.From] = alias.To
	}
	aliasesByNormalizedSource := make(map[string]model.AltName, len(aliasesBySource))
	for source, destination := range aliasesBySource {
		normalizedSource := NormalizeTableName(source)
		// An empty alias leaves the normalized source name unchanged.
		if destination == "" {
			destination = normalizedSource
		}
		normalizedDestination := NormalizeTableName(destination)
		if previous, exists := aliasesByNormalizedSource[normalizedSource]; exists && previous.To != normalizedDestination {
			return xerrors.Errorf("ExactlyOnceSnapshot does not allow ambiguous AltNames: %q and %q normalize to %q but map to %q and %q",
				previous.From, source, normalizedSource, previous.To, normalizedDestination)
		}
		aliasesByNormalizedSource[normalizedSource] = model.AltName{From: source, To: normalizedDestination}
	}
	return nil
}

// NormalizeTableName applies the sink's naming rules to aliases and table names.
func NormalizeTableName(tableName string) string {
	result := strings.ReplaceAll(tableName, "-", "_")
	return strings.ReplaceAll(result, ".", "_")
}

func (d *ChDestination) shallUseJSON(transfer *model.Transfer) bool {
	if d.ForceJSONMode || !d.ProtocolUnspecified {
		return d.ForceJSONMode
	}
	// kostyl while HTTP pusher writes bytes as base64 strings
	if transfer.Src != nil && transfer.Src.GetProviderType() == "metrika" {
		return false
	}
	if transfer.Type == abstract.TransferTypeSnapshotOnly {
		return true
	}
	return model.IsAppendOnlySource(transfer.Src)
}

// ToSinkParams converts the model into sink properties object, which contains extra information which depends on transfer type
func (d *ChDestination) ToSinkParams(transfer *model.Transfer) (ChDestinationWrapper, error) {
	wrapper := newChDestinationWrapper(*d)
	wrapper.useJSON = d.shallUseJSON(transfer)
	connectionParams, err := ConnectionParamsFromDestination(d)
	if err != nil {
		return ChDestinationWrapper{}, xerrors.Errorf("unable to resolve connection params from destination: %w", err)
	}
	wrapper.connectionParams = *connectionParams
	return *wrapper, nil
}

// ToReplicationFromPGSinkParams converts the model into sink properties object that would be constructed for a replication from PostgreSQL
func (d *ChDestination) ToReplicationFromPGSinkParams() ChDestinationWrapper {
	return *newChDestinationWrapper(*d)
}

func (d *ChDestination) FillDependentFields(transfer *model.Transfer) {
	if value, err := transfer.FeatureLabel(model.FeatureLabelCHExactlyOnceSnapshot); err == nil {
		switch value {
		case "on":
			d.ExactlyOnceSnapshot = true
		case "off":
			d.ExactlyOnceSnapshot = false
		default:
			logger.Log.Warn("ignoring invalid ClickHouse exactly-once snapshot label; keeping endpoint setting",
				log.String("transfer_id", transfer.ID),
				log.String("label", string(model.FeatureLabelCHExactlyOnceSnapshot)),
				log.String("value", value))
		}
	}

	if !model.IsAppendOnlySource(transfer.Src) && !transfer.SnapshotOnly() {
		d.IsUpdateable = true
		if d.ShardCol != "" {
			d.ShardCol = ""
			logger.Log.Warn("turned off sharding on ch-dst, sharding is allowed only for queue-src")
		}
	}
}

// ChDestinationWrapper implements ChSinkParams
type ChDestinationWrapper struct {
	Model            *ChDestination
	host             *conn_clickhouse.Host // host is here, bcs it needed only in SinkServer/SinkTable
	connectionParams connectionParams
	hosts            []*conn_clickhouse.Host
	useJSON          bool // useJSON is calculated in runtime, not by the model
}

func (d ChDestinationWrapper) InsertSettings() InsertParams {
	return d.Model.InsertParams
}

// newChDestinationWrapper copies the model provided to it in order to be able to modify the fields in it
func newChDestinationWrapper(model ChDestination) *ChDestinationWrapper {
	return &ChDestinationWrapper{
		Model: &model,
		host: &conn_clickhouse.Host{
			Name:       "",
			HTTPPort:   model.HTTPPort,
			NativePort: model.NativePort,
			ShardName:  "",
		},
		connectionParams: connectionParams{
			User:           model.User,
			Password:       string(model.Password),
			Database:       model.Database,
			Hosts:          make([]*conn_clickhouse.Host, 0),
			Shards:         make(map[string][]*conn_clickhouse.Host),
			Secure:         model.SSLEnabled || model.MdbClusterID != "",
			PemFileContent: model.PemFileContent,
			ClusterID:      model.MdbClusterID,
			resolveHosts:   nil,
		},
		hosts:   make([]*conn_clickhouse.Host, 0),
		useJSON: false,
	}
}

func (d ChDestinationWrapper) RootCertPaths() []string {
	return d.Model.RootCACertPaths
}

func (d ChDestinationWrapper) ReadTimeout() time.Duration {
	return 5 * time.Minute
}

func (d ChDestinationWrapper) Cleanup() model.CleanupType {
	return d.Model.Cleanup
}

func (d ChDestinationWrapper) MdbClusterID() string {
	return d.connectionParams.ClusterID
}

func (d ChDestinationWrapper) ChClusterName() string {
	return d.Model.ChClusterName
}

func (d ChDestinationWrapper) User() string {
	return d.connectionParams.User
}

func (d ChDestinationWrapper) Password() string {
	password := string(d.connectionParams.Password)
	if password == "" {
		password = string(d.Model.Password)
	}
	return password
}

func (d ChDestinationWrapper) ResolvePassword() (string, error) {
	rawPassword := string(d.connectionParams.Password)
	if rawPassword == "" {
		rawPassword = string(d.Model.Password)
	}
	password, err := ResolvePassword(d.MdbClusterID(), d.User(), rawPassword)

	return password, err
}

func (d ChDestinationWrapper) Database() string {
	return d.Model.Database
}

func (d ChDestinationWrapper) Partition() string {
	return d.Model.Partition
}

func (d ChDestinationWrapper) Host() *conn_clickhouse.Host {
	return d.host
}

func (d ChDestinationWrapper) SSLEnabled() bool {
	return d.Model.SSLEnabled || d.MdbClusterID() != "" || d.connectionParams.Secure
}

func (d ChDestinationWrapper) TTL() string {
	return d.Model.TTL
}

func (d ChDestinationWrapper) IsUpdateable() bool {
	return d.Model.IsUpdateable
}

func (d ChDestinationWrapper) UpsertAbsentToastedRows() bool {
	return d.Model.UpsertAbsentToastedRows
}

func (d ChDestinationWrapper) InferSchema() bool {
	return d.Model.InferSchema
}

func (d ChDestinationWrapper) GetIsSchemaMigrationDisabled() bool {
	return d.Model.IsSchemaMigrationDisabled
}

func (d ChDestinationWrapper) UploadAsJSON() bool {
	return d.useJSON
}

func (d ChDestinationWrapper) AnyAsString() bool {
	return d.Model.AnyAsString
}

func (d ChDestinationWrapper) SystemColumnsFirst() bool {
	return d.Model.SystemColumnsFirst
}

func (d ChDestinationWrapper) AltHosts() []*conn_clickhouse.Host {
	return d.connectionParams.Hosts
}

func (d ChDestinationWrapper) ResolveHosts(ctx context.Context) ([]*conn_clickhouse.Host, error) {
	return d.connectionParams.currentHosts(ctx)
}

func (d ChDestinationWrapper) UseSchemaInTableName() bool {
	return d.Model.UseSchemaInTableName
}

func (d ChDestinationWrapper) ShardCol() string {
	return d.Model.ShardCol
}

func (d ChDestinationWrapper) Interval() time.Duration {
	return d.Model.Interval
}

func (d ChDestinationWrapper) Tables() map[string]string {
	altNamesMap := map[string]string{}
	for _, altName := range d.Model.AltNamesList {
		altNamesMap[altName.From] = altName.To
	}
	return altNamesMap
}

func (d ChDestinationWrapper) ShardByTransferID() bool {
	return d.Model.ShardByTransferID
}

func (d ChDestinationWrapper) ShardByRoundRobin() bool {
	return d.Model.ShardByRoundRobin
}

func (d ChDestinationWrapper) Rotation() *model.RotatorConfig {
	return d.Model.Rotation
}

func (d ChDestinationWrapper) Shards() map[string][]*conn_clickhouse.Host {
	return d.connectionParams.Shards
}

func (d ChDestinationWrapper) ColumnToShardName() map[string]string {
	columnValueToShardNameMap := map[string]string{}
	for _, ColumnValueToShardName := range d.Model.ColumnValueToShardNameList {
		columnValueToShardNameMap[ColumnValueToShardName.ColumnValue] = ColumnValueToShardName.ShardName
	}
	return columnValueToShardNameMap
}

func (d ChDestinationWrapper) PemFileContent() string {
	return d.connectionParams.PemFileContent
}

func (d ChDestinationWrapper) MakeChildServerParams(host *conn_clickhouse.Host) ChSinkServerParams {
	newChDestination := *d.Model
	newChDestinationWrapper := ChDestinationWrapper{
		Model:            &newChDestination,
		host:             host,
		connectionParams: d.connectionParams,
		hosts:            d.hosts,
		useJSON:          d.useJSON,
	}
	return newChDestinationWrapper
}

func (d ChDestinationWrapper) MakeChildShardParams(altHosts []*conn_clickhouse.Host) ChSinkShardParams {
	newChDestination := *d.Model
	newChDestinationWrapper := ChDestinationWrapper{
		Model:            &newChDestination,
		host:             new(conn_clickhouse.Host),
		connectionParams: d.connectionParams,
		hosts:            altHosts,
		useJSON:          d.useJSON,
	}
	newChDestinationWrapper.connectionParams.Hosts = altHosts

	return newChDestinationWrapper
}

// SetShards
// we can set model variables, bcs we make copy of ChDestination in NewChDestinationV1
func (d ChDestinationWrapper) SetShards(shards map[string][]*conn_clickhouse.Host) {
	d.connectionParams.Shards = make(map[string][]*conn_clickhouse.Host)
	d.connectionParams.SetShards(shards)
}

func (d *ChDestination) GetConnectionID() string {
	return d.ConnectionID
}

func (d ChDestinationWrapper) GetConnectionID() string {
	return d.Model.GetConnectionID()
}
