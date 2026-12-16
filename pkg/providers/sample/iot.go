package sample

import (
	_ "embed"
	"encoding/json"
	"math/rand"
	"time"

	"github.com/brianvoe/gofakeit/v6"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
	"github.com/transferia/transferia/pkg/util"
	ytschema "go.ytsaurus.tech/yt/go/schema"
)

//go:embed data/iot-data.json
var iotJSONData []byte

type iotData struct {
	EventTypes      []string `json:"eventTypes"`
	DeviceTypes     []string `json:"deviceTypes"`
	MetricTypes     []string `json:"metricTypes"`
	DeviceStatuses  []string `json:"deviceStatuses"`
	EventSeverities []string `json:"eventSeverities"`
	EventSources    []string `json:"eventSources"`
}

var iotMarshaledData iotData

func init() {
	if err := json.Unmarshal(iotJSONData, &iotMarshaledData); err != nil {
		panic(err)
	}
}

const (
	sampleSourceEventID       = "event_id"
	sampleSourceTimeColumn    = "event_utc_ts"
	sampleSourceEventType     = "event_type"
	sampleSourceDeviceID      = "device_id"
	sampleSourceDeviceType    = "device_type"
	sampleSourceMetricValue   = "metric_value"
	sampleSourceMetricType    = "metric_type"
	sampleSourceLocationID    = "location_id"
	sampleSourceDeviceStatus  = "device_status"
	sampleSourceEventSeverity = "event_severity"
	sampleSourceEventSource   = "event_source"
	generateCustomIDLength    = 12
)

var (
	_ StreamingData = (*IotData)(nil)

	iotDataColumnSchema = abstract.NewTableSchema([]abstract.ColSchema{
		{ColumnName: sampleSourceEventID, DataType: ytschema.TypeString.String(), Required: true, PrimaryKey: true},
		{ColumnName: sampleSourceTimeColumn, DataType: ytschema.TypeTimestamp.String(), Required: true, PrimaryKey: true},
		{ColumnName: sampleSourceEventType, DataType: ytschema.TypeString.String(), Required: true},
		{ColumnName: sampleSourceDeviceID, DataType: ytschema.TypeString.String(), Required: true},
		{ColumnName: sampleSourceDeviceType, DataType: ytschema.TypeString.String(), Required: true},
		{ColumnName: sampleSourceMetricValue, DataType: ytschema.TypeFloat64.String(), Required: true},
		{ColumnName: sampleSourceMetricType, DataType: ytschema.TypeString.String(), Required: true},
		{ColumnName: sampleSourceLocationID, DataType: ytschema.TypeInt64.String(), Required: true},
		{ColumnName: sampleSourceDeviceStatus, DataType: ytschema.TypeString.String(), Required: true},
		{ColumnName: sampleSourceEventSeverity, DataType: ytschema.TypeString.String(), Required: true},
		{ColumnName: sampleSourceEventSource, DataType: ytschema.TypeString.String(), Required: true},
	})
	iotDataColumns = []string{
		sampleSourceEventID,
		sampleSourceTimeColumn,
		sampleSourceEventType,
		sampleSourceDeviceID,
		sampleSourceDeviceType,
		sampleSourceMetricValue,
		sampleSourceMetricType,
		sampleSourceLocationID,
		sampleSourceDeviceStatus,
		sampleSourceEventSeverity,
		sampleSourceEventSource,
	}
)

type IotData struct {
	table         string
	eventID       string
	eventTime     time.Time
	eventType     string
	deviceID      string
	deviceType    string
	metricValue   float64
	metricType    string
	locationID    int64
	deviceStatus  string
	eventSeverity string
	eventSource   string
}

func (i *IotData) TableName() abstract.TableID {
	return abstract.TableID{
		Namespace: "",
		Name:      i.table,
	}
}

func (i *IotData) ToChangeItem(offset int64) abstract.ChangeItem {
	return abstract.ChangeItem{
		ID:          0,
		LSN:         uint64(offset),
		CommitTime:  uint64(i.eventTime.UnixNano()),
		Counter:     0,
		Kind:        abstract.InsertKind,
		Schema:      "",
		Table:       i.table,
		PartID:      "",
		TableSchema: iotDataColumnSchema,
		ColumnNames: iotDataColumns,
		ColumnValues: []interface{}{
			i.eventID,
			i.eventTime,
			i.eventType,
			i.deviceID,
			i.deviceType,
			i.metricValue,
			i.metricType,
			i.locationID,
			i.deviceStatus,
			i.eventSeverity,
			i.eventSource,
		},
		OldKeys:          abstract.EmptyOldKeys(),
		Size:             abstract.RawEventSize(util.SizeOfStruct(*i) - uint64(len(i.table))),
		TxID:             "",
		Query:            "",
		QueueMessageMeta: changeitem.QueueMessageMeta{TopicName: "", PartitionNum: 0, Offset: 0, Index: 0, SourcePositionV2: nil},
	}
}

func NewIot(
	table string,
) *IotData {
	return &IotData{
		table:         table,
		eventID:       generateCustomID(generateCustomIDLength),
		eventTime:     time.Now(),
		eventType:     gofakeit.RandomString(iotMarshaledData.EventTypes),
		deviceID:      gofakeit.UUID(),
		deviceType:    gofakeit.RandomString(iotMarshaledData.DeviceTypes),
		metricValue:   gofakeit.Float64Range(0, 100),
		metricType:    gofakeit.RandomString(iotMarshaledData.MetricTypes),
		locationID:    gofakeit.Int64(),
		deviceStatus:  gofakeit.RandomString(iotMarshaledData.DeviceStatuses),
		eventSeverity: gofakeit.RandomString(iotMarshaledData.EventSeverities),
		eventSource:   gofakeit.RandomString(iotMarshaledData.EventSources),
	}
}

func generateCustomID(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	id := make([]byte, length)
	for i := range id {
		id[i] = charset[rand.Intn(len(charset))]
	}
	return string(id)
}
