package dblog

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math"
	"math/big"
	"net"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgtype"
	"github.com/shopspring/decimal"
	"github.com/transferia/transferia/library/go/core/xerrors"
)

// LocalKeyOrder compares source-decoded PK tuples using the saved PostgreSQL order.
// It has no SQL connection and never interprets SQL literals as keys.
type LocalKeyOrder struct {
	columns []KeyColumn
}

type localKeyValue struct {
	integer    int64
	real       float64
	float4Bits uint32
	text       string
	data       []byte
	uuid       [16]byte
	numeric    pgtype.Numeric
	tid        pgtype.TID
}

// NewLocalKeyOrder accepts only the explicitly supported builtin scalar OIDs.
func NewLocalKeyOrder(columns []KeyColumn) (*LocalKeyOrder, error) {
	if len(columns) == 0 {
		return nil, xerrors.Errorf("primary key is empty")
	}
	for _, column := range columns {
		if compatible, reason := CheckLocalKeyCompatibility(column); !compatible {
			return nil, xerrors.Errorf("column %q: %s", column.Schema.ColumnName, reason)
		}
	}
	return &LocalKeyOrder{columns: append([]KeyColumn(nil), columns...)}, nil
}

// Compare returns -1, 0, or 1 in PostgreSQL's lexicographic PK order.
func (o *LocalKeyOrder) Compare(a, b []any) (int, error) {
	left, err := o.normalize(a)
	if err != nil {
		return 0, xerrors.Errorf("normalize left key: %w", err)
	}
	right, err := o.normalize(b)
	if err != nil {
		return 0, xerrors.Errorf("normalize right key: %w", err)
	}
	return o.compare(left, right), nil
}

func (o *LocalKeyOrder) normalize(key []any) ([]localKeyValue, error) {
	if len(key) != len(o.columns) {
		return nil, xerrors.Errorf("key arity: expected %d components, got %d", len(o.columns), len(key))
	}
	values := make([]localKeyValue, len(key))
	for i, column := range o.columns {
		value, err := localValue(column.TypeOID, key[i])
		if err != nil {
			return nil, xerrors.Errorf("column %q: %w", column.Schema.ColumnName, err)
		}
		values[i] = value
	}
	return values, nil
}

func (o *LocalKeyOrder) compare(a, b []localKeyValue) int {
	for i, column := range o.columns {
		if sign := compareLocalValue(column.TypeOID, &a[i], &b[i]); sign != 0 {
			return sign
		}
	}
	return 0
}

func compareLocalValue(oid uint32, a, b *localKeyValue) int {
	switch oid {
	case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.OIDOID, pgtype.BoolOID, pgtype.TimestamptzOID:
		return cmp.Compare(a.integer, b.integer)
	case pgtype.UUIDOID:
		return bytes.Compare(a.uuid[:], b.uuid[:])
	case pgtype.ByteaOID, pgtype.MacaddrOID:
		return bytes.Compare(a.data, b.data)
	case pgtype.TIDOID:
		return cmp.Or(cmp.Compare(a.tid.BlockNumber, b.tid.BlockNumber), cmp.Compare(a.tid.OffsetNumber, b.tid.OffsetNumber))
	case pgtype.Float4OID, pgtype.Float8OID:
		// PostgreSQL sorts NaN last.
		if math.IsNaN(a.real) || math.IsNaN(b.real) {
			return cmp.Compare(b.real, a.real)
		}
		return cmp.Compare(a.real, b.real)
	case pgtype.NumericOID:
		aClass, bClass := numericClass(a.numeric), numericClass(b.numeric)
		if aClass != 0 || bClass != 0 {
			return cmp.Compare(aClass, bClass)
		}
		if a.numeric.Exp == b.numeric.Exp {
			return a.numeric.Int.Cmp(b.numeric.Int)
		}
		return decimal.NewFromBigInt(a.numeric.Int, a.numeric.Exp).Cmp(decimal.NewFromBigInt(b.numeric.Int, b.numeric.Exp))
	case pgtype.BPCharOID:
		return strings.Compare(strings.TrimRight(a.text, " "), strings.TrimRight(b.text, " "))
	default:
		return strings.Compare(a.text, b.text)
	}
}

func numericClass(n pgtype.Numeric) int {
	if n.NaN {
		return 2
	}
	switch n.InfinityModifier {
	case pgtype.Infinity, pgtype.NegativeInfinity:
		return int(n.InfinityModifier)
	}
	return 0
}

func integerKey(value any, oid uint32) (int64, error) {
	var integer int64
	switch v := value.(type) {
	case int, int16, int32, int64:
		integer = reflect.ValueOf(v).Int()
	case uint32, pgtype.OID:
		integer = int64(reflect.ValueOf(v).Uint())
	case *pgtype.OID:
		if v == nil {
			return 0, xerrors.Errorf("null key")
		}
		integer = int64(*v)
	case string:
		var err error
		integer, err = strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, xerrors.Errorf("invalid exact integer: %w", err)
		}
	default:
		return 0, xerrors.Errorf("expected integer key, got %T", value)
	}
	if oid == pgtype.Int2OID && (integer < math.MinInt16 || integer > math.MaxInt16) {
		return 0, xerrors.Errorf("smallint out of range")
	}
	if oid == pgtype.Int4OID && (integer < math.MinInt32 || integer > math.MaxInt32) {
		return 0, xerrors.Errorf("integer out of range")
	}
	if oid == pgtype.OIDOID && (integer < 0 || integer > math.MaxUint32) {
		return 0, xerrors.Errorf("oid out of range")
	}
	return integer, nil
}

// The signed PostgreSQL wire value counts microseconds from 2000, with
// -infinity and infinity at its extremes. Unlike UnixMicro it covers the
// entire PostgreSQL range, including years beyond 294247.
func timestamptzKey(value any) (int64, error) {
	var ts pgtype.Timestamptz
	switch v := value.(type) {
	case time.Time:
		ts = pgtype.Timestamptz{Time: v, Status: pgtype.Present}
	case pgtype.InfinityModifier:
		if v != pgtype.Infinity && v != pgtype.NegativeInfinity {
			return 0, xerrors.New("invalid timestamptz infinity modifier")
		}
		ts = pgtype.Timestamptz{Status: pgtype.Present, InfinityModifier: v}
	case string:
		if err := ts.DecodeText(nil, []byte(v)); err != nil {
			t, err := time.Parse(time.RFC3339Nano, v)
			if err != nil {
				return 0, xerrors.Errorf("invalid timestamptz key: %w", err)
			}
			ts = pgtype.Timestamptz{Time: t, Status: pgtype.Present}
		}
	default:
		return 0, xerrors.Errorf("expected timestamptz key, got %T", value)
	}
	var buf [8]byte
	data, err := ts.EncodeBinary(nil, buf[:0])
	if err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint64(data)), nil
}

func timestamptzFromKey(key int64) pgtype.Timestamptz {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(key))
	var ts pgtype.Timestamptz
	_ = ts.DecodeBinary(nil, buf[:]) // Every eight-byte value decodes.
	return ts
}

func localValue(oid uint32, value any) (localKeyValue, error) {
	var result localKeyValue
	// Snapshot and WAL values can differ in their Go representation.
	if pg, ok := value.(interface{ Get() any }); ok {
		if v := reflect.ValueOf(pg); v.Kind() == reflect.Pointer && v.IsNil() {
			return result, xerrors.New("null key")
		}
		value = pg.Get()
	}
	if value == nil {
		return result, xerrors.New("null key")
	}
	if number, ok := value.(json.Number); ok {
		value = string(number)
	}
	var err error
	switch oid {
	case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.OIDOID:
		result.integer, err = integerKey(value, oid)
	case pgtype.TimestamptzOID:
		result.integer, err = timestamptzKey(value)
	case pgtype.BoolOID:
		var boolean bool
		switch v := value.(type) {
		case bool:
			boolean = v
		case string:
			boolean, err = strconv.ParseBool(v)
		default:
			return result, xerrors.Errorf("expected boolean key, got %T", value)
		}
		if boolean {
			result.integer = 1
		}
	case pgtype.UUIDOID:
		switch v := value.(type) {
		case [16]byte:
			result.uuid = v
		case uuid.UUID:
			result.uuid = v
		case []byte:
			if len(v) != 16 {
				return result, xerrors.Errorf("uuid requires 16 bytes")
			}
			copy(result.uuid[:], v)
		case string:
			result.uuid, err = uuid.Parse(v)
		default:
			return result, xerrors.Errorf("expected uuid key, got %T", value)
		}
	case pgtype.ByteaOID:
		data, ok := value.([]byte)
		if !ok || data == nil {
			return result, xerrors.Errorf("expected non-null raw bytea, got %T", value)
		}
		result.data = data
	case pgtype.MacaddrOID:
		switch v := value.(type) {
		case net.HardwareAddr:
			result.data = v
		case []byte:
			result.data = v
		case string:
			result.data, err = net.ParseMAC(v)
		default:
			return result, xerrors.Errorf("expected macaddr key, got %T", value)
		}
		if err == nil && len(result.data) != 6 {
			err = xerrors.Errorf("macaddr must contain six bytes")
		}
	case pgtype.TIDOID:
		switch v := value.(type) {
		case pgtype.TID:
			result.tid = v
		case string:
			if !strings.HasPrefix(v, "(") || !strings.HasSuffix(v, ")") {
				return result, xerrors.Errorf("invalid tid")
			}
			err = result.tid.DecodeText(nil, []byte(v))
		default:
			return result, xerrors.Errorf("expected tid key, got %T", value)
		}
		if err == nil && result.tid.Status != pgtype.Present {
			err = xerrors.Errorf("null or undefined tid")
		}
	case pgtype.BitOID, pgtype.VarbitOID:
		switch v := value.(type) {
		case pgtype.Varbit:
			if v.Status != pgtype.Present || v.Len < 0 || int64(len(v.Bytes)) != (int64(v.Len)+7)/8 {
				err = xerrors.Errorf("bits require their exact length and packed bytes")
				break
			}
			text, _ := v.EncodeText(nil, make([]byte, 0, v.Len)) // Present values always encode.
			result.text = string(text)
		case string:
			if strings.ContainsFunc(v, func(bit rune) bool { return bit != '0' && bit != '1' }) {
				return result, xerrors.Errorf("invalid bit string")
			}
			if len(v) > math.MaxInt32 {
				err = xerrors.Errorf("bits require their exact length and packed bytes")
			}
			result.text = v
		default:
			return result, xerrors.Errorf("expected bit string key, got %T", value)
		}
	case pgtype.Float4OID, pgtype.Float8OID:
		switch v := value.(type) {
		case float32:
			result.float4Bits = math.Float32bits(v)
			result.real = float64(v)
		case float64:
			result.real = v
		case string:
			width := 64
			if oid == pgtype.Float4OID {
				width = 32
			}
			result.real, err = strconv.ParseFloat(v, width)
		default:
			return result, xerrors.Errorf("expected floating-point key, got %T", value)
		}
		if oid == pgtype.Float4OID {
			rounded := float32(result.real)
			if !math.IsInf(result.real, 0) && math.IsInf(float64(rounded), 0) {
				return result, xerrors.Errorf("real out of range")
			}
			if result.float4Bits == 0 {
				result.float4Bits = math.Float32bits(rounded)
			}
			result.real = float64(rounded)
		}
	case pgtype.NumericOID:
		switch v := value.(type) {
		case pgtype.Numeric:
			result.numeric = v
		case pgtype.InfinityModifier:
			result.numeric = pgtype.Numeric{Status: pgtype.Present, InfinityModifier: v}
		case string:
			if strings.ContainsAny(v, "eE") {
				number, err := decimal.NewFromString(v)
				if err != nil {
					return result, xerrors.Errorf("parse scaled numeric key: %w", err)
				}
				result.numeric = pgtype.Numeric{Int: number.Coefficient(), Exp: number.Exponent(), Status: pgtype.Present}
				break
			}
			err = result.numeric.DecodeText(nil, []byte(v))
		default:
			return result, xerrors.Errorf("expected numeric key, got %T", value)
		}
		if err == nil && (result.numeric.Status != pgtype.Present || (numericClass(result.numeric) == 0 && result.numeric.Int == nil)) {
			err = xerrors.Errorf("null or undefined numeric")
		}
		if err == nil && numericClass(result.numeric) == 0 && (result.numeric.Exp < -16383 || result.numeric.Exp > 131072) {
			err = xerrors.Errorf("numeric exponent exceeds PostgreSQL limits")
		}
	case pgtype.TextOID, pgtype.VarcharOID, pgtype.BPCharOID:
		text, ok := value.(string)
		if !ok {
			return result, xerrors.Errorf("expected text key, got %T", value)
		}
		if !utf8.ValidString(text) || strings.ContainsRune(text, 0) {
			return result, xerrors.Errorf("text key must be valid UTF8 without NUL")
		}
		result.text = text
	default:
		return result, xerrors.Errorf("unsupported local key OID %d", oid)
	}
	if err != nil {
		return result, xerrors.Errorf("parse key for PostgreSQL OID %d: %w", oid, err)
	}
	return result, nil
}

func encodeBoundPayload(oid uint32, v *localKeyValue) string {
	switch oid {
	case pgtype.Int2OID, pgtype.Int4OID, pgtype.Int8OID, pgtype.OIDOID, pgtype.BoolOID, pgtype.TimestamptzOID:
		return strconv.FormatInt(v.integer, 10)
	case pgtype.UUIDOID:
		return hex.EncodeToString(v.uuid[:])
	case pgtype.ByteaOID, pgtype.MacaddrOID:
		return hex.EncodeToString(v.data)
	case pgtype.TIDOID:
		return strconv.FormatUint(uint64(v.tid.BlockNumber), 10) + "," + strconv.FormatUint(uint64(v.tid.OffsetNumber), 10)
	case pgtype.BitOID, pgtype.VarbitOID:
		return strconv.Itoa(len(v.text)) + ":" + v.text
	case pgtype.Float4OID:
		return strconv.FormatUint(uint64(v.float4Bits), 16)
	case pgtype.Float8OID:
		return strconv.FormatUint(math.Float64bits(v.real), 16)
	case pgtype.NumericOID:
		switch numericClass(v.numeric) {
		case -1:
			return "-Infinity"
		case 1:
			return "Infinity"
		case 2:
			return "NaN"
		}
		return v.numeric.Int.String() + ":" + strconv.FormatInt(int64(v.numeric.Exp), 10)
	}
	return v.text
}

func encodeKeyIDComponent(oid uint32, v *localKeyValue) string {
	switch oid {
	case pgtype.Float4OID, pgtype.Float8OID:
		switch {
		case math.IsNaN(v.real):
			return "nan"
		case v.real == 0:
			return "0"
		}
	case pgtype.NumericOID:
		if numericClass(v.numeric) == 0 {
			return decimal.NewFromBigInt(v.numeric.Int, v.numeric.Exp).String()
		}
	case pgtype.BPCharOID:
		return strings.TrimRight(v.text, " ")
	}
	return encodeBoundPayload(oid, v)
}

// EncodeBound produces versioned exact payloads, never SQL literals or JSON numbers.
func (o *LocalKeyOrder) EncodeBound(key []any) ([]BoundValue, error) {
	values, err := o.normalize(key)
	if err != nil {
		return nil, err
	}
	bound := make([]BoundValue, len(values))
	for i, column := range o.columns {
		bound[i] = BoundValue{TypeOID: column.TypeOID, Value: "1:" + encodeBoundPayload(column.TypeOID, &values[i])}
	}
	return bound, nil
}

func (o *LocalKeyOrder) decodeBound(bound []BoundValue) ([]localKeyValue, error) {
	if len(bound) != len(o.columns) {
		return nil, xerrors.Errorf("bound arity: expected %d, got %d", len(o.columns), len(bound))
	}
	key := make([]localKeyValue, len(bound))
	for i, column := range o.columns {
		payload, versionOK := strings.CutPrefix(bound[i].Value, "1:")
		if bound[i].TypeOID != column.TypeOID || !versionOK {
			return nil, xerrors.Errorf("bound %d has incompatible OID or version", i)
		}
		raw, err := decodeBoundPayload(column.TypeOID, payload)
		if err == nil {
			key[i], err = localValue(column.TypeOID, raw)
		}
		if err != nil {
			return nil, xerrors.Errorf("bound %d: %w", i, err)
		}
	}
	return key, nil
}

func decodeBoundPayload(oid uint32, payload string) (any, error) {
	switch oid {
	case pgtype.TimestamptzOID:
		key, err := strconv.ParseInt(payload, 10, 64)
		if err != nil {
			return nil, xerrors.Errorf("parse timestamptz bound: %w", err)
		}
		return timestamptzFromKey(key), nil
	case pgtype.UUIDOID, pgtype.ByteaOID, pgtype.MacaddrOID:
		data, err := hex.DecodeString(payload)
		if err != nil {
			return nil, xerrors.Errorf("decode hexadecimal bound for OID %d: %w", oid, err)
		}
		return data, nil
	case pgtype.TIDOID:
		return "(" + payload + ")", nil
	case pgtype.BitOID, pgtype.VarbitOID:
		length, text, ok := strings.Cut(payload, ":")
		if !ok || length != strconv.Itoa(len(text)) {
			return nil, xerrors.New("invalid bit bound length")
		}
		return text, nil
	case pgtype.Float4OID:
		bits, err := strconv.ParseUint(payload, 16, 32)
		if err != nil {
			return nil, xerrors.Errorf("parse float4 bound bits: %w", err)
		}
		return math.Float32frombits(uint32(bits)), nil
	case pgtype.Float8OID:
		bits, err := strconv.ParseUint(payload, 16, 64)
		if err != nil {
			return nil, xerrors.Errorf("parse float8 bound bits: %w", err)
		}
		return math.Float64frombits(bits), nil
	case pgtype.NumericOID:
		if coefficient, exponent, ok := strings.Cut(payload, ":"); ok {
			integer, ok := new(big.Int).SetString(coefficient, 10)
			if !ok {
				return nil, xerrors.New("invalid numeric bound coefficient")
			}
			exp, err := strconv.ParseInt(exponent, 10, 32)
			if err != nil {
				return nil, xerrors.Errorf("parse numeric bound exponent: %w", err)
			}
			return pgtype.Numeric{Int: integer, Exp: int32(exp), Status: pgtype.Present}, nil
		}
		if payload != "NaN" && payload != "Infinity" && payload != "-Infinity" {
			return nil, xerrors.New("invalid numeric bound")
		}
	case pgtype.BoolOID:
		if payload != "0" && payload != "1" {
			return nil, xerrors.New("invalid boolean bound")
		}
		return payload == "1", nil
	}
	return payload, nil
}

// KeyID normalizes PostgreSQL equality classes and length-prefixes components.
func (o *LocalKeyOrder) KeyID(key []any) (string, error) {
	values, err := o.normalize(key)
	if err != nil {
		return "", err
	}
	var identity strings.Builder
	for i, column := range o.columns {
		component := encodeKeyIDComponent(column.TypeOID, &values[i])
		identity.WriteString(strconv.Itoa(len(component)))
		identity.WriteByte(':')
		identity.WriteString(component)
	}
	return identity.String(), nil
}
