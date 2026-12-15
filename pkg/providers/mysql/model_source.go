package mysql

import (
	"context"
	"hash/fnv"
	"regexp"
	"strings"
	"time"

	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/model"
	"go.uber.org/zap/zapcore"
)

type MysqlFlavorType string

const (
	MysqlFlavorTypeMysql            = "mysql"
	MysqlFlavorTypeMariaDB          = "mariadb"
	DefaultReplicationFlushInterval = time.Second
)

type MysqlTrackerStorage string

type MysqlSource struct {
	Host              string `log:"true"`
	User              string `log:"true"`
	Password          model.SecretString
	ClusterID         string   `log:"true"`
	ServerID          uint32   `log:"true"`
	IncludeTableRegex []string `log:"true"`
	ExcludeTableRegex []string `log:"true"`
	IsPublic          bool     `log:"true"`
	Database          string   `log:"true"`
	TLSFile           string
	SubNetworkID      string   `log:"true"`
	SecurityGroupIDs  []string `log:"true"`
	Port              int      `log:"true"`
	Timezone          string   `log:"true"`
	BufferLimit       uint32   `log:"true"`
	UseFakePrimaryKey bool     `log:"true"`
	IsHomo            bool     `json:"-" log:"true"`

	ObjectTransferSettings MysqlObjectTransferSettings `log:"true"`
	// Deprecated: use ObjectTransferSettings.
	PreSteps *MysqlDumpSteps `log:"true"`
	// Deprecated: use ObjectTransferSettings.
	PostSteps *MysqlDumpSteps `log:"true"`

	TrackerDatabase string `log:"true"`

	ConsistentSnapshot          bool `log:"true"`
	SnapshotDegreeOfParallelism int  `log:"true"`
	AllowDecimalAsFloat         bool `log:"true"`

	NoTracking  bool `log:"true"` // deprecated: use Tracker
	YtTracking  bool `log:"true"` // deprecated: use Tracker
	YdbTracking bool `log:"true"` // deprecated: use Tracker

	Tracker      MysqlTrackerStorage `log:"true"` // deprecated: we only have one tracker now
	PlzNoHomo    bool                `log:"true"` // forcefully disable homo features, mostly for tests
	RootCAFiles  []string
	ConnectionID string `log:"true"`

	ReplicationFlushInterval time.Duration `log:"true"`
	UserEnabledTls           *bool         // tls config set by user explicitly
}

var _ model.Source = (*MysqlSource)(nil)
var _ model.WithConnectionID = (*MysqlSource)(nil)
var _ model.EndpointParamsDbDefaults = (*MysqlSource)(nil)
var _ model.ConnectionChecker = (*MysqlSource)(nil)

func (s *MysqlSource) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	return logger.MarshalSanitizedObject(s, enc)
}

func (s *MysqlSource) InitServerID(transferID string) {
	if s.ServerID != 0 {
		return
	}
	hash := fnv.New32()
	_, _ = hash.Write([]byte(transferID))
	s.ServerID = hash.Sum32()
}

func (s *MysqlSource) fulfilledIncludesImpl(tID abstract.TableID, firstIncludeOnly bool) (result []string) {
	tIDWithSchema := strings.Join([]string{tID.Namespace, ".", tID.Name}, "")

	if s.Database != "" && s.Database != tID.Namespace {
		return result
	}
	for _, excludeRE := range s.ExcludeTableRegex {
		if matches, _ := regexp.MatchString(excludeRE, tID.Name); matches {
			return result
		}
		if matches, _ := regexp.MatchString(excludeRE, tIDWithSchema); matches {
			return result
		}
	}
	if len(s.IncludeTableRegex) == 0 {
		return []string{""}
	}
	for _, includeRE := range s.IncludeTableRegex {
		if matches, _ := regexp.MatchString(includeRE, tID.Name); matches {
			result = append(result, includeRE)
			if firstIncludeOnly {
				return result
			}
		} else if matches, _ := regexp.MatchString(includeRE, tIDWithSchema); matches {
			result = append(result, includeRE)
			if firstIncludeOnly {
				return result
			}
		}
	}
	return result
}

func (s *MysqlSource) Include(tID abstract.TableID) bool {
	return len(s.fulfilledIncludesImpl(tID, true)) > 0
}

func (s *MysqlSource) FulfilledIncludes(tID abstract.TableID) (result []string) {
	return s.fulfilledIncludesImpl(tID, false)
}

func (s *MysqlSource) AllIncludes() []string {
	return s.IncludeTableRegex
}

func (s *MysqlSource) MDBClusterID() string {
	return s.ClusterID
}

func (s *MysqlSource) GetConnectionID() string {
	return s.ConnectionID
}

func (s *MysqlSource) WithDefaults() {
	s.WithEssentialDefaults()
	s.WithSnapshotShardingDefaults()
}

func (s *MysqlSource) WithEssentialDefaults() {
	if s.Port == 0 {
		s.Port = 3306
	}
	if s.BufferLimit == 0 {
		s.BufferLimit = 4 * 1024 * 1024
	}
	if s.Timezone == "" {
		s.Timezone = "Local"
	}
}

func (s *MysqlSource) WithSnapshotShardingDefaults() {
	if s.SnapshotDegreeOfParallelism <= 0 {
		s.SnapshotDegreeOfParallelism = 4
	}
	if s.ReplicationFlushInterval == 0 {
		s.ReplicationFlushInterval = DefaultReplicationFlushInterval
	}
}

func (s *MysqlSource) HasTLS() bool {
	return s.ClusterID != "" || s.TLSFile != ""
}

func (MysqlSource) IsSource()       {}
func (MysqlSource) IsStrictSource() {}

func (MysqlSource) MaxReplicationWorkers() uint { return 1 }

func (s *MysqlSource) GetProviderType() abstract.ProviderType {
	return ProviderType
}

func (s *MysqlSource) Validate() error {
	_, err := s.SchemaCopySteps(MysqlSchemaPhasePre)
	if err != nil {
		return xerrors.Errorf("invalid MySQL schema settings: %w", err)
	}
	return nil
}

// SchemaCopySteps is the runtime entry point for selecting schema objects.
func (s *MysqlSource) SchemaCopySteps(phase MysqlSchemaPhase) (*MysqlDumpSteps, error) {
	settings, err := s.ResolveObjectTransferSettings()
	if err != nil {
		return nil, xerrors.Errorf("resolve MySQL schema settings: %w", err)
	}
	steps, err := settings.DumpSteps(phase)
	if err != nil {
		return nil, xerrors.Errorf("select MySQL schema steps: %w", err)
	}
	return steps, nil
}

func (s *MysqlSource) ResolveObjectTransferSettings() (MysqlObjectTransferSettings, error) {
	return s.ObjectTransferSettings.Resolve(s.PreSteps, s.PostSteps)
}

func (s *MysqlSource) ToStorageParams() *MysqlStorageParams {
	settings, _ := s.ResolveObjectTransferSettings()
	return &MysqlStorageParams{
		ClusterID:   s.ClusterID,
		Host:        s.Host,
		Port:        s.Port,
		User:        s.User,
		Password:    string(s.Password),
		Database:    s.Database,
		TLS:         s.HasTLS(),
		CertPEMFile: s.TLSFile,

		UseFakePrimaryKey:   s.UseFakePrimaryKey,
		DegreeOfParallelism: s.SnapshotDegreeOfParallelism,
		Timezone:            s.Timezone,
		ConsistentSnapshot:  s.ConsistentSnapshot,
		RootCAFiles:         s.RootCAFiles,

		TableFilter:            s,
		ObjectTransferSettings: settings,
		ConnectionID:           s.ConnectionID,
	}
}

func (s *MysqlSource) CheckConnection(ctx context.Context) error {
	return checkConnection(ctx, s.ToStorageParams())
}
