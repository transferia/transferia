package model

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/errors/coded"
	error_codes "github.com/transferia/transferia/pkg/errors/codes"
	"github.com/transferia/transferia/pkg/transformer"
	"go.uber.org/zap/zapcore"
	"go.ytsaurus.tech/library/go/core/log"
)

type Transfer struct {
	ID                 string
	TransferName       string
	Description        string
	Labels             string
	Status             TransferStatus
	Type               abstract.TransferType
	Runtime            abstract.Runtime
	ReplicationRuntime abstract.Runtime // if nil, use Runtime (see `RuntimeForReplication`)
	Src                Source
	Dst                Destination
	RegularSnapshot    *abstract.RegularSnapshot
	Transformation     *Transformation
	DataObjects        *DataObjects
	TypeSystemVersion  int

	AsyncOperations bool // real async operation flag

	// TODO: remove
	FolderID string
	CloudID  string
	Author   string
}

const (
	// LatestVersion is the current (most recent) version of the typesystem. Increment this when adding a new fallback.
	//
	// At any moment, fallbacks can only be "to" any version preceding the latest.
	//
	// Zero value is reserved and MUST NOT be used.
	//
	// When incrementing this value, DO ADD a link to the function(s) implementing this fallback to CHANGELOG.md in the current directory
	LatestVersion int = 10
	// NewTransfersVersion is the version of the typesystem set for new transfers. It must be less or equal to the LatestVersion.
	//
	// To upgrade typesystem version, the following process should be applied:
	// 1. LatestVersion is increased & fallbacks are introduced in the first PR. NewTransfersVersion stays the same!
	// 2. Controlplane and dataplane are deployed and dataplane now contains the fallbacks for a new version.
	// 3. The second PR increases NewTransfersVersion. When a controlplane with this change is deployed, dataplanes already have the required fallbacks.
	NewTransfersVersion int = 10
)

func (f *Transfer) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("ID", f.ID)
	enc.AddString("TransferName", f.TransferName)
	enc.AddString("Description", f.Description)
	enc.AddString("Labels", f.Labels)
	enc.AddString("Type", string(f.Type))
	enc.AddString("FolderID", f.FolderID)
	enc.AddString("CloudID", f.CloudID)
	if err := enc.AddReflected("SnapshotRuntime", f.Runtime); err != nil {
		return xerrors.Errorf("snapshot runtime log serialization failed: %w", err)
	}
	if err := enc.AddReflected("ReplicationRuntime", f.ReplicationRuntime); err != nil {
		return xerrors.Errorf("replication runtime log serialization failed: %w", err)
	}
	if s, ok := f.Src.(zapcore.ObjectMarshaler); ok {
		if err := enc.AddObject("Source", s); err != nil {
			return xerrors.Errorf("transfer source serialization failed: %w", err)
		}
	} else {
		enc.AddString("Source", "***HIDDEN***")
	}
	if d, ok := f.Dst.(zapcore.ObjectMarshaler); ok {
		if err := enc.AddObject("Destination", d); err != nil {
			return xerrors.Errorf("transfer destination serialization failed: %w", err)
		}
	} else {
		enc.AddString("Destination", "***HIDDEN***")
	}
	if f.RegularSnapshot != nil {
		if err := enc.AddReflected("RegularSnapshot", *f.RegularSnapshot); err != nil {
			return xerrors.Errorf("regular snapshot serialization failed: %w", err)
		}
	} else {
		enc.AddString("RegularSnapshot", "nil")
	}
	if f.Transformation != nil {
		if err := enc.AddReflected("Transformation", *f.Transformation); err != nil {
			return xerrors.Errorf("transfer transformation serialization failed: %w", err)
		}
	} else {
		enc.AddString("Transformation", "nil")
	}
	return nil
}

func (f *Transfer) LogTrasformersChain(lgr log.Logger) {
	if !f.HasTransformation() {
		lgr.Info("public (user-defined) transformers chain: none")
		lgr.Info("extra (system) transformers is absent")
		return
	}

	if f.HasPublicTransformation() {
		publicChain := buildTransformersChainNames(f.Transformation.Transformers.Transformers)
		lgr.Infof("public (user-defined) transformers chain: %s", publicChain)
	} else {
		lgr.Info("public (user-defined) transformers chain: none")
	}

	if f.HasExtraTransformation() {
		fullChain := make([]abstract.Transformer, 0)
		for _, cfg := range f.TransformationConfigs() {
			tr, err := transformer.New(cfg.Type(), cfg.Config(), lgr, abstract.TransformationRuntimeOpts{
				JobIndex:            f.CurrentJobIndex(),
				ExactlyOnceSnapshot: false,
			})
			if err != nil {
				lgr.Warnf("unable to init transformer %s for logging: %v", cfg.Type(), err)
				continue
			}
			fullChain = append(fullChain, tr)
		}
		fullChain = append(fullChain, f.Transformation.ExtraTransformers...)
		lgr.Infof("full (user-defined + system) transformers chain: %s", buildTransformersChainNamesFromRuntime(fullChain))
	} else {
		lgr.Info("extra (system) transformers is absent")
	}
}

func buildTransformersChainNames(transformers []transformer.Transformer) string {
	if len(transformers) == 0 {
		return "none"
	}
	names := make([]string, len(transformers))
	for i, tr := range transformers {
		names[i] = string(tr.Type())
	}
	return strings.Join(names, "->")
}

func buildTransformersChainNamesFromRuntime(transformers []abstract.Transformer) string {
	if len(transformers) == 0 {
		return "none"
	}
	names := make([]string, len(transformers))
	for i, tr := range transformers {
		names[i] = string(tr.Type())
	}
	return strings.Join(names, "->")
}

func (f *Transfer) SnapshotOnly() bool {
	return f.Type == abstract.TransferTypeSnapshotOnly
}

func (f *Transfer) IncrementOnly() bool {
	return f.Type == abstract.TransferTypeIncrementOnly
}

func (f *Transfer) SnapshotAndIncrement() bool {
	return f.Type == abstract.TransferTypeSnapshotAndIncrement
}

// RuntimeType used by external references:
//
//	taxi/atlas/saas/data-transfer/transfer/internal/runtime/metering
//	taxi/atlas/saas/data-transfer/transfer/internal/workflow
//	taxi/atlas/saas/data-transfer/transfer/internal/workflow/gotest
func (f *Transfer) RuntimeType() string {
	if f.Runtime != nil {
		return string(f.Runtime.Type())
	}
	return "local"
}

func (f *Transfer) DstType() abstract.ProviderType {
	if f == nil || f.Dst == nil {
		return abstract.ProviderTypeNone
	}
	return f.Dst.GetProviderType()
}

func (f *Transfer) DstJSON() string {
	b, err := json.Marshal(f.Dst)
	if err != nil {
		return ""
	}
	return string(b)
}

func (f *Transfer) SrcType() abstract.ProviderType {
	if f == nil || f.Src == nil {
		return abstract.ProviderTypeNone
	}
	return f.Src.GetProviderType()
}

func (f *Transfer) SrcJSON() string {
	b, err := json.Marshal(f.Src)
	if err != nil {
		return ""
	}
	return string(b)
}

func (f *Transfer) IsQueueToS3Replication() bool {
	_, dstOk := f.Dst.(QueueToS3Destination)
	_, srcOk := f.Src.(QueueToS3Source)
	return f.Type == abstract.TransferTypeIncrementOnly && dstOk && srcOk
}

func (f *Transfer) WithDefault() {
	if f.Src != nil {
		f.Src.WithDefaults()
	}
	if f.Dst != nil {
		f.Dst.WithDefaults()
	}
	if f.Runtime != nil {
		f.Runtime.WithDefaults()
	}
	if f.ReplicationRuntime != nil {
		f.ReplicationRuntime.WithDefaults()
	}
}

// FillDependentFields
//
// Should be called every time when new transfer object created
// For now, it's called:
// - in repository, when building transfer object from the db
// - in transitive uploading, when creating synthetic transfer
// - in e2e-tests, when building transfer object from endpoints (helpers: MakeTransfer/InitSrcDst)
func (f *Transfer) FillDependentFields() {
	if f.TypeSystemVersion == 0 {
		// the LatestVersion is used here instead of the NewTransfersVersion for test purposes
		f.TypeSystemVersion = LatestVersion
	}
	if schmegacy, ok := f.Src.(LegacyFillDependentFields); ok {
		schmegacy.FillDependentFields(f)
	}
	if schmegacy, ok := f.Dst.(LegacyFillDependentFields); ok {
		schmegacy.FillDependentFields(f)
	}
}

func (f *Transfer) IsAbstract2() bool {
	switch e := f.Src.(type) {
	case Abstract2Source:
		return e.IsAbstract2(f.Dst)
	default:
		return false
	}
}

func (f *Transfer) Validate() error {
	if !f.SnapshotOnly() && f.RegularSnapshot != nil && f.RegularSnapshot.Enabled {
		return xerrors.Errorf("regular snapshot not supported for %v transfer", f.Type)
	}
	if err := ValidateQueueCDCReplication(
		f.Type,
		f.Src,
		f.Dst,
		f.Transformation,
		f.DataObjects,
	); err != nil {
		return err
	}
	if f.RegularSnapshot != nil && len(f.RegularSnapshot.Incremental) > 0 {
		if includes, ok := f.Src.(Includeable); ok {
			var missedTables []abstract.TableID
			for _, table := range f.RegularSnapshot.Incremental {
				if !includes.Include(table.TableID()) {
					missedTables = append(missedTables, table.TableID())
				}
			}
			if len(missedTables) > 0 {
				return xerrors.Errorf("invalid incremental tables: missed %v tables in source: %v", len(missedTables), missedTables)
			}
		}
	}
	if !f.SnapshotOnly() {
		if limited, isLimitedSrc := f.Src.(ReplicationWorkersLimitedSource); isLimitedSrc {
			maxWorkers := limited.MaxReplicationWorkers()
			if rt, isSharding := f.RuntimeForReplication().(abstract.ShardingTaskRuntime); isSharding {
				if rt.ReplicationWorkersNum() > int(maxWorkers) {
					msg := "source of type %s supports at most %d replication worker(s), but %d configured"
					return xerrors.Errorf(msg, f.SrcType(), maxWorkers, rt.ReplicationWorkersNum())
				}
			}
		}
	}
	if dst, ok := f.Dst.(SourceCompatibility); ok {
		if err := dst.Compatible(f.Src, f.Type); err != nil {
			return xerrors.Errorf("target is not compatible with source: %w", err)
		}
	}
	if src, ok := f.Src.(DestinationCompatibility); ok {
		if err := src.Compatible(f.Dst, f.Type); err != nil {
			return xerrors.Errorf("source is not compatible with target: %w", err)
		}
	}

	return nil
}

func ValidateQueueCDCReplication(
	transferType abstract.TransferType,
	src Source,
	dst Destination,
	transformation *Transformation,
	dataObjects *DataObjects,
) error {
	if transferType != abstract.TransferTypeIncrementOnly {
		return nil
	}
	if _, ok := src.(QueueToS3Source); !ok {
		return nil
	}

	if _, ok := dst.(QueueOffsetDependantDestination); ok && transformation != nil &&
		transformation.Transformers != nil && len(transformation.Transformers.Transformers) > 0 {
		return xerrors.Errorf("transformations are not supported for replication to %s", dst.GetProviderType())
	}

	if _, ok := dst.(SingleTableDestination); !ok {
		return nil
	}
	if parsedSource, ok := src.(Parseable); ok {
		for parserName := range parsedSource.Parser() {
			if parserName == "debezium.common" || parserName == "debezium.lb" {
				return xerrors.Errorf("Debezium parser is not supported for replication to %s: the event stream may contain multiple CDC tables", dst.GetProviderType())
			}
		}
	}
	tableSource, ok := src.(Includeable)
	if !ok {
		return nil
	}

	objects := dataObjects.GetIncludeObjects()
	if len(objects) == 0 {
		objects = tableSource.AllIncludes()
	}
	if len(objects) != 1 {
		return xerrors.Errorf("replication to %s supports exactly one CDC table, got %d", dst.GetProviderType(), len(objects))
	}

	tableID, err := abstract.ParseTableIDForProvider(objects[0], src.GetProviderType())
	if err != nil {
		return xerrors.Errorf("unable to validate the CDC table %q: %w", objects[0], err)
	}
	if strings.Contains(tableID.Namespace, "*") || strings.Contains(tableID.Name, "*") {
		return xerrors.Errorf("replication to %s requires one exact CDC table, got %q", dst.GetProviderType(), objects[0])
	}
	return nil
}

func (f *Transfer) ValidateDataObjects() error {
	tableSet := map[abstract.TableID]bool{}
	for _, obj := range f.DataObjects.IncludeObjects {
		tid, err := abstract.ParseTableIDForProvider(obj, f.SrcType())
		if err != nil {
			return xerrors.Errorf("unable to parse obj: %s: %w", obj, err)
		}
		if !f.Include(*tid) {
			return xerrors.Errorf("table: %s not included in source", obj)
		}
		if tableSet[*tid] {
			return xerrors.Errorf("dublicate table: %s", obj)
		}
		tableSet[*tid] = true
	}
	return nil
}

func (f *Transfer) RegularSnapshotJSON() []byte {
	data, err := json.Marshal(f.RegularSnapshot)
	if err != nil {
		return []byte(`{}`)
	}
	return data
}

func (f *Transfer) RegularSnapshotEnabled() bool {
	return f.RegularSnapshot != nil && f.RegularSnapshot.Enabled
}

func (f *Transfer) HasTransformation() bool {
	return f.HasPublicTransformation() || f.HasExtraTransformation()
}

func (f *Transfer) TransformationConfigs() []transformer.Transformer {
	if !f.HasPublicTransformation() {
		return nil
	}
	return f.Transformation.Transformers.Transformers
}

func (f *Transfer) HasPublicTransformation() bool {
	return f.Transformation != nil &&
		f.Transformation.Transformers != nil &&
		len(f.Transformation.Transformers.Transformers) > 0
}

func (f *Transfer) HasExtraTransformation() bool {
	return f.Transformation != nil && len(f.Transformation.ExtraTransformers) > 0
}

func (f *Transfer) AddExtraTransformer(transformer abstract.Transformer) error {
	if f.Transformation == nil {
		f.Transformation = new(Transformation)
	}
	f.Transformation.ExtraTransformers = append(f.Transformation.ExtraTransformers, transformer)
	return nil
}

func (f *Transfer) TransformationJSON() ([]byte, error) {
	if f.Transformation == nil || f.Transformation.Transformers == nil {
		return []byte(`{}`), nil
	}

	return json.Marshal(f.Transformation.Transformers)
}

func (f *Transfer) TransformationFromJSON(value string) error {
	transformation, err := NewTransformationFromJSON(value)
	if err != nil {
		return xerrors.Errorf("cannot make transformation from JSON string: %w", err)
	}
	f.Transformation = transformation
	return nil
}

func (f *Transfer) IsIncremental() bool {
	if !f.SnapshotOnly() {
		return false
	}
	if f.RegularSnapshot == nil || len(f.RegularSnapshot.Incremental) == 0 {
		return false
	}
	return true
}

func (f *Transfer) CanReloadFromState() bool {
	if f.IncrementOnly() {
		return false
	}
	if f.RegularSnapshot == nil || len(f.RegularSnapshot.Incremental) == 0 {
		return false
	}
	return true
}

func (f *Transfer) ParallelismParams() *abstract.ShardUploadParams {
	parallelismParams := abstract.DefaultShardUploadParams()

	if paralleledRuntime, ok := f.Runtime.(abstract.ShardingTaskRuntime); ok {
		if paralleledRuntime.SnapshotWorkersNum() > 0 {
			parallelismParams.JobCount = paralleledRuntime.SnapshotWorkersNum()
		}
		if paralleledRuntime.SnapshotThreadsNumPerWorker() > 0 {
			parallelismParams.ProcessCount = paralleledRuntime.SnapshotThreadsNumPerWorker()
		}
	}

	if serializer, ok := f.Dst.(Serializable); ok {
		_, saveTxOrder := serializer.Serializer()
		if saveTxOrder {
			parallelismParams.ProcessCount = 1
		}
	}

	return parallelismParams
}

func (f *Transfer) RuntimeForReplication() abstract.Runtime {
	if f.ReplicationRuntime != nil {
		return f.ReplicationRuntime
	}
	return f.Runtime
}

func (f *Transfer) IsSnapshotSharded() bool {
	if rt, ok := f.Runtime.(abstract.ShardingTaskRuntime); ok {
		return rt.SnapshotWorkersNum() > 1
	}
	return false
}

func (f *Transfer) IsSnapshotInSingleWorkerMode() bool {
	return !f.IsSnapshotSharded()
}

func (f *Transfer) IsMain() bool {
	if rt, ok := f.Runtime.(abstract.ShardingTaskRuntime); ok {
		return rt.SnapshotIsMain()
	}
	return true
}

func (f *Transfer) CurrentJobIndex() int {
	if f.Runtime == nil {
		return 0
	}
	if rt, ok := f.Runtime.(abstract.ShardingTaskRuntime); ok {
		return rt.CurrentJobIndex()
	}
	return 0
}

func (f *Transfer) DataObjectsFromJSON(objects string) error {
	if objects == "{}" || objects == "null" || objects == "" {
		return nil
	}
	objs := new(DataObjects)
	err := json.Unmarshal([]byte(objects), objs)
	if err != nil {
		return xerrors.Errorf("unable to load data objects json: %w", err)
	}
	f.DataObjects = objs
	return nil
}

func (f *Transfer) DataObjectsJSON() (string, error) {
	j, err := json.Marshal(f.DataObjects)
	return string(j), err
}

func (f *Transfer) FilterObjects(result abstract.TableMap) (abstract.TableMap, error) {
	if f.DataObjects == nil || len(f.DataObjects.IncludeObjects) == 0 {
		return result, nil
	}
	var errs []error
	res := map[abstract.TableID]abstract.TableInfo{}
	for _, obj := range f.DataObjects.IncludeObjects {
		tid, err := abstract.ParseTableIDForProvider(obj, f.SrcType())
		if err != nil {
			errs = append(errs, xerrors.Errorf("unable to parse obj: %s: %w", obj, err))
			continue
		}
		info, ok := result[*tid]
		if !ok {
			errs = append(errs, coded.Errorf(error_codes.FilteredObjectNotFound, "object: %s not found in source", obj))
			continue
		}
		res[*tid] = info
	}
	if err := errors.Join(errs...); err != nil {
		return nil, xerrors.Errorf("unable to filter transfer objects: %w", err)
	}
	return res, nil
}

func (f *Transfer) IncludeTableList() ([]abstract.TableID, error) {
	var res []abstract.TableID
	if f.DataObjects != nil {
		for _, obj := range f.DataObjects.IncludeObjects {
			tid, err := abstract.ParseTableIDForProvider(obj, f.SrcType())
			if err != nil {
				return nil, xerrors.Errorf("unable to parse object: %s: %w", obj, err)
			}
			res = append(res, *tid)
		}
	}
	return res, nil
}

func (f *Transfer) Include(tID abstract.TableID) bool {
	if f.DataObjects == nil || len(f.DataObjects.IncludeObjects) == 0 {
		return true
	}
	for _, obj := range f.DataObjects.IncludeObjects {
		parsedTID, _ := abstract.ParseTableIDForProvider(obj, f.SrcType())
		if parsedTID != nil && *parsedTID == tID {
			return true
		}
	}
	return false
}

// SystemLabel method is used to access system labels for transfer.
// System labels are special reserved labels which are used to control some
// hidden experimental transfer features
func (f *Transfer) FeatureLabel(name FeatureLabel) (string, error) {
	labelMap := map[string]string{}
	if err := json.Unmarshal([]byte(f.Labels), &labelMap); err != nil {
		return "", xerrors.Errorf("error parsing transfer labels: %w", err)
	}
	val, ok := labelMap[string(name)]
	if !ok {
		return "", xerrors.Errorf("transfer label '%s' is not set", name)
	}
	return val, nil
}

func (f *Transfer) LabelsRaw() string {
	return f.Labels
}

func (f *Transfer) Copy(name string) Transfer {
	return Transfer{
		ID:                 name,
		TransferName:       f.TransferName,
		Description:        f.Description,
		Labels:             f.Labels,
		Status:             f.Status,
		Type:               f.Type,
		Runtime:            f.Runtime,
		ReplicationRuntime: f.ReplicationRuntime,
		Src:                f.Src,
		Dst:                f.Dst,
		RegularSnapshot:    f.RegularSnapshot,
		Transformation:     f.Transformation,
		DataObjects:        f.DataObjects,
		TypeSystemVersion:  f.TypeSystemVersion,
		FolderID:           f.FolderID,
		CloudID:            f.CloudID,
		Author:             f.Author,
		AsyncOperations:    f.AsyncOperations,
	}
}

func (f *Transfer) IsAsyncCHExp() bool {
	val, err := f.FeatureLabel(FeatureLabelAsyncCH)
	if err != nil || val != "on" {
		return false
	}
	_, isTrueAsyncSource := f.Src.(AsyncPartSource)
	return isTrueAsyncSource
}
