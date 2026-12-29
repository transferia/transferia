package dblog

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/transferia/transferia/internal/logger"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/abstract/changeitem"
)

const (
	defaultSeparator        = "#"
	FallbackChunkSize       = uint64(100_000)
	DefaultChunkSizeInBytes = uint64(10_000_000)

	AlwaysTrueWhereStatement = abstract.WhereStatement("1 = 1")
	emptySQLTuple            = "()"
)

type TypeSupport int

const (
	TypeSupported   TypeSupport = 1
	TypeUnsupported TypeSupport = 2
	TypeUnknown     TypeSupport = 3
)

type ChangeItemConverter func(val interface{}, colSchema abstract.ColSchema) (string, error)

// WALNormalize rewrites one contiguous WAL segment into the effects its part owns.
// The caller must await application before submitting another segment or a snapshot.
type WALNormalize func(context.Context, []abstract.ChangeItem) ([]abstract.ChangeItem, error)

// ChangeKeyImages identifies both original key images, before local filtering.
type ChangeKeyImages func(item *abstract.ChangeItem) (oldKey, newKey string, err error)

func InferChunkSize(storage abstract.SizeableStorage, tableID abstract.TableID, chunkSizeInBytes uint64) (uint64, error) {
	tableSize, err := storage.TableSizeInBytes(tableID)
	if err != nil {
		return 0, xerrors.Errorf("failed to resolve table size: %w", err)
	}

	rowsCount, err := storage.EstimateTableRowsCount(tableID)
	if err != nil {
		return 0, xerrors.Errorf("failed to estimate table rows count: %w", err)
	}

	if rowsCount == 0 {
		logger.Log.Infof("EstimateTableRowsCount returned 0, choosing fallbackChunkSize: %d", FallbackChunkSize)
		return FallbackChunkSize, nil
	}

	if tableSize == 0 {
		logger.Log.Infof("TableSizeInBytes returned 0, choosing fallbackChunkSize: %d", FallbackChunkSize)
		return FallbackChunkSize, nil
	}

	avgRowSizeInBytes := tableSize / rowsCount

	return chunkSizeInBytes / avgRowSizeInBytes, nil
}

func MakeNextWhereStatement(primaryKey, lowBound []string) abstract.WhereStatement {
	if len(primaryKey) == 0 || len(lowBound) == 0 {
		return AlwaysTrueWhereStatement
	}

	sqlPrimaryKeyTuple := MakeSQLTuple(primaryKey)
	sqlLowBoundTuple := MakeSQLTuple(lowBound)

	whereStatement := abstract.WhereStatement(fmt.Sprintf("%s > %s", sqlPrimaryKeyTuple, sqlLowBoundTuple))

	return whereStatement
}

func MakeSQLTuple(stringArray []string) string {
	if len(stringArray) == 0 {
		return emptySQLTuple
	}

	return fmt.Sprintf("(%s)", strings.Join(stringArray, ","))
}

func PKeysToStringArr(item *abstract.ChangeItem, primaryKey []string, converter ChangeItemConverter) ([]string, error) {
	keyValue := make([]string, len(primaryKey))

	fastTableSchema := changeitem.MakeFastTableSchema(item.TableSchema.Columns())
	var columnNamesIndices map[string]int
	values := item.ColumnValues
	if item.KeysChanged() || item.Kind == abstract.DeleteKind {
		columnNamesIndices = make(map[string]int, len(item.OldKeys.KeyNames))
		for i, columnName := range item.OldKeys.KeyNames {
			columnNamesIndices[columnName] = i
		}
		values = item.OldKeys.KeyValues
	} else {
		columnNamesIndices = item.ColumnNameIndices()
	}

	for i, key := range primaryKey {
		index, ok := columnNamesIndices[key]
		if !ok || index >= len(values) {
			return nil, xerrors.Errorf("missing primary key column %q in %s", key, item.Kind)
		}
		itemVal := values[index]
		itemColSchema := fastTableSchema[changeitem.ColumnName(key)]

		strVal, err := converter(itemVal, itemColSchema)
		if err != nil {
			return nil, xerrors.Errorf("failed to represent item value: %w", err)
		}

		keyValue[i] = strVal
	}

	return keyValue, nil
}

func ResolvePrimaryKeyColumns(
	ctx context.Context,
	storage abstract.Storage,
	tableID abstract.TableID,
	checkTypeCompatibility func(keyType string) TypeSupport,
) ([]string, error) {

	schema, err := storage.TableSchema(ctx, abstract.TableDescriptionFromID(tableID))
	if err != nil {
		return nil, xerrors.Errorf("unable to get table schema tableID: %s, err: %w", tableID, err)
	}

	var primaryKey []string

	for _, column := range schema.Columns() {
		if column.PrimaryKey {
			primaryKey = append(primaryKey, column.ColumnName)
			switch checkTypeCompatibility(column.OriginalType) {
			case TypeSupported:
			case TypeUnsupported:
				return nil, abstract.NewFatalError(xerrors.Errorf("unsupported by data-transfer incremental snapshot type: %s, column: %s", column.OriginalType, column.ColumnName))
			case TypeUnknown:
				return nil, abstract.NewFatalError(xerrors.Errorf("unknown type: %s, column: %s", column.OriginalType, column.ColumnName))
			}
		}
	}

	if len(primaryKey) == 0 {
		return nil, xerrors.Errorf("table %s without primary key - it's unsupported case", tableID.Name)
	}

	return primaryKey, nil
}

func stringArrToString(stringArray []string, separator string) string {
	var builder strings.Builder

	for _, str := range stringArray {
		length := strconv.Itoa(len(str))

		builder.WriteString(length)
		builder.WriteString(separator)
		builder.WriteString(str)
	}

	return builder.String()
}

// MissingWritableColumn identifies partial WAL images for both part routing
// and snapshot reconciliation. Generated columns may be omitted; NULL is a value.
func MissingWritableColumn(item *abstract.ChangeItem) (string, bool) {
	for _, column := range item.TableSchema.Columns() {
		if column.Expression == "" && !slices.Contains(item.ColumnNames, column.ColumnName) {
			return column.ColumnName, true
		}
	}
	return "", false
}

func ResolveChunkMapFromArr(items []abstract.ChangeItem, primaryKey []string, converter ChangeItemConverter, keyImages ChangeKeyImages) (map[string]abstract.ChangeItem, error) {
	chunk := make(map[string]abstract.ChangeItem, len(items))
	for i := range items {
		_, key, err := resolveChangeKeyImages(&items[i], primaryKey, converter, keyImages)
		if err != nil {
			return nil, xerrors.Errorf("failed to resolve snapshot key: %w", err)
		}
		chunk[key] = items[i]
	}
	return chunk, nil
}

func resolveChangeKeyImages(item *abstract.ChangeItem, primaryKey []string, converter ChangeItemConverter, keyImages ChangeKeyImages) (oldKey, newKey string, err error) {
	if keyImages != nil {
		return keyImages(item)
	}
	keyForKind := func(kind changeitem.Kind) (string, error) {
		image := *item
		image.Kind = kind
		values, err := PKeysToStringArr(&image, primaryKey, converter)
		return stringArrToString(values, defaultSeparator), err
	}
	// A primary-key move can supersede rows at either end of the move.
	if item.Kind == abstract.UpdateKind || item.Kind == abstract.DeleteKind {
		oldKey, err = keyForKind(abstract.DeleteKind)
		if err != nil {
			return "", "", xerrors.Errorf("resolve old key: %w", err)
		}
	}
	if item.Kind == abstract.UpdateKind || item.Kind == abstract.InsertKind {
		newKey, err = keyForKind(abstract.InsertKind)
		if err != nil {
			return "", "", xerrors.Errorf("resolve new key: %w", err)
		}
	}
	return oldKey, newKey, nil
}

func ConvertArrayToString(array []string) (string, error) {
	jsonData, err := json.Marshal(array)
	if err != nil {
		return "", err
	}

	return string(jsonData), nil
}

func ConvertStringToArray(jsonString string) ([]string, error) {
	var array []string
	err := json.Unmarshal([]byte(jsonString), &array)
	if err != nil {
		return nil, err
	}

	return array, nil
}
