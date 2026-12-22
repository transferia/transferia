package ydb

import (
	"context"
	"path/filepath"
	"strings"
	"time"

	"github.com/transferia/transferia/internal/logger"
	core_metrics "github.com/transferia/transferia/library/go/core/metrics"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	ydb_credentials "github.com/ydb-platform/ydb-go-sdk/v3/credentials"
	ydb_options "github.com/ydb-platform/ydb-go-sdk/v3/table/options"
	"go.uber.org/zap/zapcore"
)

const dataTransferConsumerName = "__data_transfer_consumer"

type YdbColumnsFilterType string

const (
	YdbColumnsBlackList YdbColumnsFilterType = "blacklist"
	YdbColumnsWhiteList YdbColumnsFilterType = "whitelist"
)

type ChangeFeedModeType string

const (
	ChangeFeedModeUpdates         ChangeFeedModeType = "UPDATES"
	ChangeFeedModeNewImage        ChangeFeedModeType = "NEW_IMAGE"
	ChangeFeedModeNewAndOldImages ChangeFeedModeType = "NEW_AND_OLD_IMAGES"
)

type CommitMode string

const (
	CommitModeUnspecified CommitMode = ""
	CommitModeAsync       CommitMode = "ASYNC"
	CommitModeNone        CommitMode = "NONE"
	CommitModeSync        CommitMode = "SYNC"
)

type YdbColumnsFilter struct {
	TableNamesRegexp  string
	ColumnNamesRegexp string
	Type              YdbColumnsFilterType
}

type YdbSource struct {
	DatabaseID         string             `log:"true"`
	IsOnPremise        bool               `log:"true"`
	Database           string             `log:"true"`
	Instance           string             `log:"true"`
	Tables             []string           `log:"true"` // actually it's 'paths', but migrating...
	TableColumnsFilter []YdbColumnsFilter `log:"true"`
	SubNetworkID       string             `log:"true"`
	SecurityGroupIDs   []string           `log:"true"`
	Underlay           bool               `log:"true"`
	UseFullPaths       bool               `log:"true"` // can be useful to deal with names collision

	TLSEnabled       bool `log:"true"`
	RootCAFiles      []string
	TLSCACertificate string

	// replication stuff:
	ChangeFeedMode               ChangeFeedModeType `log:"true"`
	ChangeFeedRetentionPeriod    *time.Duration     `log:"true"` // not suitable for pre-created (custom) changefeed
	ChangeFeedCustomName         string             `log:"true"` // user can specify pre-created feed's name, otherwise it will created with name == transferID
	ChangeFeedCustomConsumerName string             `log:"true"`
	BufferSize                   model.BytesSize    `log:"true"` // it's not some real buffer size - see comments to waitLimits() method in kafka-source
	CommitMode                   CommitMode         `log:"true"`

	// auth stuff:
	Token            model.SecretString
	UserdataAuth     bool   `log:"true"`
	ServiceAccountID string `log:"true"`
	TokenServiceURL  string `log:"true"`
	SAKeyContent     string
	OAuth2Config     *ydb_credentials.OAuth2Config

	// storage
	IsSnapshotSharded     bool   `log:"true"`
	CopyFolder            string `log:"true"`
	ParseQueueParallelism int    `log:"true"`
}

var _ model.Source = (*YdbSource)(nil)

func (s *YdbSource) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	return logger.MarshalSanitizedObject(s, enc)
}

func (s *YdbSource) MDBClusterID() string {
	if s.IsOnPremise {
		return ""
	}
	if s.DatabaseID != "" {
		return s.DatabaseID
	}
	return s.Instance + s.Database
}

func (s *YdbSource) IsUnderlayOnlyEndpoint() {}

func (s *YdbSource) ServiceAccountIDs() []string {
	if s.ServiceAccountID != "" {
		return []string{s.ServiceAccountID}
	}
	return nil
}

func (s *YdbSource) IsSource() {}

func (s *YdbSource) WithDefaults() {

	if s.ChangeFeedMode == "" {
		s.ChangeFeedMode = ChangeFeedModeNewImage
	}
	if s.BufferSize == 0 {
		s.BufferSize = 100 * 1024 * 1024
	}
}

func (s *YdbSource) Include(tID abstract.TableID) bool {
	return len(s.FulfilledIncludes(tID)) > 0
}

func makePaths(currPath string) (string, string) {
	currPathWithTrailingSlash := currPath
	currPathWithoutTrailingSlash := currPath
	if strings.HasSuffix(currPath, "/") {
		currPathWithoutTrailingSlash = strings.TrimSuffix(currPath, "/")
	} else {
		currPathWithTrailingSlash = currPath + "/"
	}
	return currPathWithTrailingSlash, currPathWithoutTrailingSlash
}

func MakeYDBRelPath(useFullPaths bool, paths []string, tableName string) string {
	tableName = strings.TrimLeft(tableName, "/")
	if !useFullPaths {
		for _, folderPath := range paths {
			folderPath = strings.TrimLeft(folderPath, "/")
			folderPathWithTrailingSlash, folderPathWithoutTrailingSlash := makePathsTrailingSlashVariants(folderPath)
			if tableName == folderPath || strings.HasPrefix(tableName, folderPathWithTrailingSlash) {
				basePath := filepath.Dir(folderPathWithoutTrailingSlash)
				result := strings.TrimPrefix(tableName, basePath+"/")
				return strings.TrimPrefix(result, "/")
			}
		}
	}
	return tableName
}

func MatchchangeFeedMode(ydbMode ydb_options.ChangefeedMode) ChangeFeedModeType {
	switch ydbMode {
	case ydb_options.ChangefeedModeUpdates:
		return ChangeFeedModeUpdates
	case ydb_options.ChangefeedModeNewAndOldImages:
		return ChangeFeedModeNewAndOldImages
	case ydb_options.ChangefeedModeNewImage:
		return ChangeFeedModeNewImage
	default:
		return ""
	}
}

func ConvertTableMapToYDBRelPath(params *YdbStorageParams, tableMap abstract.TableMap) abstract.TableMap {
	result := abstract.TableMap{}
	for tableID, tableInfo := range tableMap {
		newTableID := tableID
		newTableID.Name = MakeYDBRelPath(params.UseFullPaths, params.Tables, tableID.Name)
		result[newTableID] = tableInfo
	}
	return result
}

func (s *YdbSource) FulfilledIncludes(tableID abstract.TableID) []string {
	if len(s.Tables) == 0 { // 'root' case
		return []string{""}
	} else { // 'tables & directories' case
		for _, originalPath := range s.Tables {
			path := strings.TrimLeft(originalPath, "/")
			tableName := strings.TrimLeft(tableID.Name, "/")
			pathWithTrailingSlash, _ := makePaths(path)
			if tableName == path || strings.HasPrefix(tableName, pathWithTrailingSlash) {
				return []string{originalPath}
			}
		}
		return nil
	}
}

func (s *YdbSource) AllIncludes() []string {
	return s.Tables
}

func (s *YdbSource) GetProviderType() abstract.ProviderType {
	return ProviderType
}

func (s *YdbSource) Validate() error {
	if s.IsOnPremise && s.Instance == "" {
		return xerrors.New("instance parameter must be specified")
	}
	return nil
}

func (s *YdbSource) ExtraTransformers(_ context.Context, _ *model.Transfer, _ core_metrics.Registry) ([]abstract.Transformer, error) {
	var result []abstract.Transformer
	if !s.UseFullPaths {
		result = append(result, NewYDBRelativePathTransformer(s.Tables))
	}
	return result, nil
}

func (s *YdbSource) ToStorageParams() *YdbStorageParams {
	return &YdbStorageParams{
		Database:           s.Database,
		Instance:           s.Instance,
		Tables:             s.Tables,
		TableColumnsFilter: s.TableColumnsFilter,
		UseFullPaths:       s.UseFullPaths,
		MaxBatchLen:        0,
		MaxBatchSize:       0,
		Token:              s.Token,
		ServiceAccountID:   s.ServiceAccountID,
		UserdataAuth:       s.UserdataAuth,
		SAKeyContent:       s.SAKeyContent,
		TokenServiceURL:    s.TokenServiceURL,
		OAuth2Config:       s.OAuth2Config,
		RootCAFiles:        s.RootCAFiles,
		TLSEnabled:         s.TLSEnabled,
		TLSCACertificate:   s.TLSCACertificate,
		IsSnapshotSharded:  s.IsSnapshotSharded,
		CopyFolder:         s.CopyFolder,
	}
}

func (*YdbSource) IsIncremental() {}

func (*YdbSource) SupportsStartCursorValue() bool { return true }

func (s *YdbSource) customConsumerOrDefault() string {
	if s.ChangeFeedCustomConsumerName == "" {
		return dataTransferConsumerName
	}
	return s.ChangeFeedCustomConsumerName
}

func (s *YdbSource) shouldFillMissingColumns() bool {
	switch s.ChangeFeedMode {
	case ChangeFeedModeNewImage, ChangeFeedModeNewAndOldImages:
		return true
	default:
		return false
	}
}
