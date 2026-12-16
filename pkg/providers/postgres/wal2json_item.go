package postgres

import (
	"github.com/jackc/pgtype"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
)

// This is basically an abstract.ChangeItem, but with two additional fields:
// * columntypeoids
// * oldkeys.keytypeoids
// Note that historically abstract.ChangeItem's structure was exactly the same
// as the structure of objects we received from wal2json, since PostgreSQL was
// one of the first endpoints implemented in DataTransfer. Later ChangeItem had
// to encompass other databases and become "abstract". There is no point in
// adding any more PostgreSQL specifics into it, so we use Wal2JSONItem for
// parsing PostgreSQL changes from wal2json now.
type Wal2JSONItem struct {
	ID             uint32               `json:"id" yson:"id"`
	LSN            uint64               `json:"nextlsn" yson:"nextlsn"`
	CommitTime     uint64               `json:"commitTime" yson:"commitTime"`
	Counter        int                  `json:"txPosition" yson:"txPosition"`
	Kind           abstract.Kind        `json:"kind" yson:"kind"`
	Schema         string               `json:"schema" yson:"schema"`
	Table          string               `json:"table" yson:"table"`
	PartID         string               `json:"part" yson:"-"`
	ColumnNames    []string             `json:"columnnames" yson:"columnnames"`
	ColumnValues   []interface{}        `json:"columnvalues,omitempty" yson:"columnvalues"`
	TableSchema    []abstract.ColSchema `json:"table_schema,omitempty" yson:"table_schema"`
	OldKeys        OldKeysType          `json:"oldkeys" yson:"oldkeys"`
	TxID           string               `json:"tx_id" yson:"-"`
	Query          string               `json:"query" yson:"-"`
	Size           abstract.EventSize   `json:"-" yson:"-"`
	ColumnTypeOIDs []pgtype.OID         `json:"columntypeoids"`

	// Logical message fields for future debezium support
	Transactional bool   `json:"transactional" yson:"transactional"`
	Prefix        string `json:"prefix" yson:"prefix"`
	Content       string `json:"content" yson:"content"`

	sourcePositionV2 *changeitem.QueuePosition
}

type OldKeysType struct {
	abstract.OldKeysType
	KeyTypeOids []pgtype.OID `json:"keytypeoids"`
}

func (w *Wal2JSONItem) toChangeItem() abstract.ChangeItem {
	return abstract.ChangeItem{
		ID:               w.ID,
		LSN:              w.LSN,
		CommitTime:       w.CommitTime,
		Counter:          w.Counter,
		Kind:             w.Kind,
		Schema:           w.Schema,
		Table:            w.Table,
		PartID:           w.PartID,
		ColumnNames:      w.ColumnNames,
		ColumnValues:     w.ColumnValues,
		TableSchema:      nil,
		OldKeys:          w.OldKeys.OldKeysType,
		Size:             w.Size,
		TxID:             w.TxID,
		Query:            w.Query,
		QueueMessageMeta: changeitem.QueueMessageMeta{TopicName: "", PartitionNum: 0, Offset: 0, Index: 0, SourcePositionV2: w.sourcePositionV2},
	}
}
