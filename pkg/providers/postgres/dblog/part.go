package dblog

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgtype"
	"github.com/jackc/pgx/v4"
	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/stringutil"
)

// Preserve the descriptor format for saved plans and cleanup of older plans.
const parentOnlyFilterPrefix = "__dt_parent_only:"

type TableMode string

const (
	TableModeRanges    TableMode = "ranges"
	TableModeUnsharded TableMode = "unsharded"
)

type BoundValue struct {
	Value   string
	TypeOID uint32
}

type KeyColumn struct {
	Schema              abstract.ColSchema
	CollationName       string
	CollationProvider   string
	TypeOID             uint32
	CollationOID        uint32
	OperatorClassOID    uint32
	TypeMod             int32
	DefaultCollationIsC bool `json:",omitempty"`
}

// Part is the immutable ownership saved in an OperationTablePart payload.
// The snapshot predicate is derived from Mode, PrimaryKey, Lower and Upper.
type Part struct {
	OperationID string
	Table       abstract.TableID
	ID          string
	Mode        TableMode
	PrimaryKey  []KeyColumn
	Lower       []BoundValue
	Upper       []BoundValue
}

func DecodePart(table abstract.TableDescription) (Part, error) {
	var part Part
	if err := json.Unmarshal(table.GetPayload(), &part); err != nil {
		return part, xerrors.Errorf("decode DBLog table part: %w", err)
	}
	if part.Mode == TableModeRanges {
		if _, err := NewPartRouter(part); err != nil {
			return part, xerrors.Errorf("invalid DBLog range: %w", err)
		}
	}
	expectedFilter, err := part.descriptorFilter()
	if err != nil {
		return part, xerrors.Errorf("decode DBLog table part: %w", err)
	}
	if table.ID() != part.Table || table.Filter != expectedFilter {
		return part, xerrors.Errorf("DBLog part ownership/filter mismatch for %s", table.Fqtn())
	}
	return part, nil
}

func (part Part) descriptorFilter() (abstract.WhereStatement, error) {
	predicate, err := part.Predicate()
	if err != nil {
		return "", err
	}
	return abstract.WhereStatement(fmt.Sprintf("%s%s|%s", parentOnlyFilterPrefix, part.Table.Fqtn(), predicate)), nil
}

func partID(operationID string, table abstract.TableDescription, index uint64) string {
	namespace := uuid.NewSHA1(uuid.NameSpaceOID, []byte(operationID))
	tableKey := strconv.Itoa(len(table.Schema)) + ":" + table.Schema + strconv.Itoa(len(table.Name)) + ":" + table.Name
	return uuid.NewSHA1(namespace, []byte(tableKey+"/"+strconv.FormatUint(index, 10))).String()
}

func keySQL(columns []KeyColumn) string {
	return stringutil.JoinStrings(", ", func(column *KeyColumn) string {
		return pgx.Identifier{column.Schema.ColumnName}.Sanitize()
	}, columns...)
}

// E literals work regardless of the session's standard_conforming_strings setting.
func boundValuesSQL(columns []KeyColumn, bound []BoundValue) (string, error) {
	order, err := NewLocalKeyOrder(columns)
	if err != nil {
		return "", xerrors.Errorf("encode DBLog SQL bound: %w", err)
	}
	key, err := order.decodeBound(bound)
	if err != nil {
		return "", xerrors.Errorf("encode DBLog SQL bound: %w", err)
	}
	escapeLiteral := strings.NewReplacer(`\`, `\\`, "'", "''")
	literals := make([]string, len(key))
	for i := range key {
		value, column := &key[i], columns[i]
		var text string
		var encoder pgtype.TextEncoder
		switch column.TypeOID {
		case pgtype.UUIDOID:
			text = uuid.UUID(value.uuid).String()
		case pgtype.ByteaOID:
			text = `\x` + hex.EncodeToString(value.data)
		case pgtype.MacaddrOID:
			text = net.HardwareAddr(value.data).String()
		case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.OIDOID:
			text = strconv.FormatInt(value.integer, 10)
		case pgtype.TimestamptzOID:
			ts := timestamptzFromKey(value.integer)
			if ts.InfinityModifier != pgtype.None {
				text = ts.InfinityModifier.String()
			} else {
				t := ts.Time.UTC()
				// PostgreSQL uses a BC suffix rather than ISO year zero.
				year, era := t.Year(), ""
				if year <= 0 {
					year, era = 1-year, " BC"
				}
				text = fmt.Sprintf("%04d%s%s", year, t.Format("-01-02 15:04:05.999999-07:00"), era)
			}
		case pgtype.BoolOID:
			text = strconv.FormatBool(value.integer != 0)
		case pgtype.Float4OID:
			text = strconv.FormatFloat(value.real, 'g', -1, 32)
		case pgtype.Float8OID:
			text = strconv.FormatFloat(value.real, 'g', -1, 64)
		case pgtype.TIDOID:
			encoder = value.tid
		case pgtype.NumericOID:
			encoder = value.numeric
		default:
			text = value.text
		}
		if encoder != nil {
			data, err := encoder.EncodeText(nil, nil)
			if err != nil {
				return "", xerrors.Errorf("encode DBLog SQL bound: %w", err)
			}
			text = string(data)
		}
		literals[i] = "E'" + escapeLiteral.Replace(text) + "'::" + strings.TrimPrefix(column.Schema.OriginalType, "pg:")
	}
	return strings.Join(literals, ", "), nil
}

// Predicate returns the snapshot SQL for the saved half-open range.
func (part Part) Predicate() (abstract.WhereStatement, error) {
	if part.Mode == TableModeUnsharded {
		return "", nil
	}
	clauses := make([]string, 0, 2)
	rowKeySQL := "ROW(" + keySQL(part.PrimaryKey) + ")"
	if part.Lower != nil {
		lower, err := boundValuesSQL(part.PrimaryKey, part.Lower)
		if err != nil {
			return "", xerrors.Errorf("build DBLog part predicate: %w", err)
		}
		clauses = append(clauses, rowKeySQL+" >= ROW("+lower+")")
	}
	if part.Upper != nil {
		upper, err := boundValuesSQL(part.PrimaryKey, part.Upper)
		if err != nil {
			return "", xerrors.Errorf("build DBLog part predicate: %w", err)
		}
		clauses = append(clauses, rowKeySQL+" < ROW("+upper+")")
	}
	return abstract.WhereStatement(strings.Join(clauses, " AND ")), nil
}
