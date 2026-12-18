package mysql

import (
	"time"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
)

// UPDATE consists of two row images. The counter identifies the after image.
func (sre *schematizedRowsEvent) changes(sequence uint32, lsn uint64, txID string) ([]abstract.ChangeItem, error) {
	event := sre.event
	step := 1
	var fill func(*abstract.ChangeItem, int)
	switch event.Action {
	case InsertAction:
		fill = sre.insert
	case DeleteAction:
		fill = sre.delete
	case UpdateAction:
		step = 2
		fill = sre.update
		if !event.IsAllColumnsPresent1() || !event.IsAllColumnsPresent2() {
			fill = sre.partialUpdate
		}
	default:
		return nil, xerrors.Errorf("unknown canal action %q", event.Action)
	}
	if len(event.Data.Rows)%step != 0 {
		return nil, xerrors.New("missing after image of binlog update")
	}
	count := len(event.Data.Rows) / step
	if count == 0 {
		// With MINIMAL, an INSERT using only defaults can have no row bytes.
		// Acknowledging it would skip a committed change.
		return nil, abstract.NewFatalError(xerrors.Errorf(
			"MySQL binlog %s event for %s.%s has no row images. Check that source sessions use binlog_row_image=FULL",
			event.Action, event.Table.Schema, event.Table.Name,
		))
	}
	base := abstract.ChangeItem{
		ID:               sequence,
		LSN:              lsn,
		CommitTime:       uint64(time.Unix(int64(event.Header.Timestamp), 0).UnixNano()),
		Counter:          0,
		Kind:             "",
		Schema:           event.Table.Schema,
		Table:            event.Table.Name,
		PartID:           "",
		ColumnNames:      sre.colNames,
		ColumnValues:     nil,
		TableSchema:      sre.schema,
		OldKeys:          abstract.EmptyOldKeys(),
		Size:             abstract.RawEventSize(uint64(event.Header.EventSize) / uint64(count)),
		TxID:             txID,
		Query:            event.Query,
		QueueMessageMeta: changeitem.QueueMessageMeta{TopicName: "", PartitionNum: 0, Offset: 0, Index: 0, SourcePositionV2: nil},
	}
	items := make([]abstract.ChangeItem, count)
	for i := range items {
		row := (i+1)*step - 1
		items[i] = base
		items[i].Counter = row
		fill(&items[i], row)
	}
	return items, nil
}

func (sre *schematizedRowsEvent) insert(item *abstract.ChangeItem, row int) {
	item.Kind = abstract.InsertKind
	item.ColumnValues = sre.GetRowValues(row)
}

func (sre *schematizedRowsEvent) delete(item *abstract.ChangeItem, row int) {
	item.Kind = abstract.DeleteKind
	item.ColumnValues = sre.GetRowValues(row)
	keys := abstract.OldKeysType{
		KeyNames:  make([]string, 0),
		KeyTypes:  make([]string, 0),
		KeyValues: make([]any, 0),
	}
	for i, col := range sre.schema.Columns() {
		if col.PrimaryKey {
			keys.KeyNames = append(keys.KeyNames, col.ColumnName)
			keys.KeyTypes = append(keys.KeyTypes, col.DataType)
			keys.KeyValues = append(keys.KeyValues, item.ColumnValues[i])
		}
	}
	item.OldKeys = keys
}

func (sre *schematizedRowsEvent) update(item *abstract.ChangeItem, row int) {
	item.Kind = abstract.UpdateKind
	item.ColumnValues = sre.GetRowValues(row)
	item.OldKeys = abstract.OldKeysType{
		KeyNames:  sre.colNames,
		KeyTypes:  nil,
		KeyValues: sre.GetRowValues(row - 1),
	}
}

func (sre *schematizedRowsEvent) partialUpdate(item *abstract.ChangeItem, row int) {
	item.Kind = abstract.UpdateKind
	item.ColumnNames = make([]string, 0)
	item.ColumnValues = make([]any, 0)
	item.OldKeys = abstract.OldKeysType{
		KeyNames:  make([]string, 0),
		KeyTypes:  nil,
		KeyValues: make([]any, 0),
	}
	for _, name := range sre.colNames {
		before := sre.HasOldValue(name)
		after := sre.HasNewValue(name)
		if !before && !after {
			continue
		}
		var value any
		if before {
			value = sre.GetColumnValue(row-1, name)
			item.OldKeys.KeyNames = append(item.OldKeys.KeyNames, name)
			item.OldKeys.KeyValues = append(item.OldKeys.KeyValues, value)
		}
		// An explicit SQL NULL replaces the old value. An absent column does not.
		if after {
			value = sre.GetColumnValue(row, name)
		}
		item.ColumnNames = append(item.ColumnNames, name)
		item.ColumnValues = append(item.ColumnValues, value)
	}
}
