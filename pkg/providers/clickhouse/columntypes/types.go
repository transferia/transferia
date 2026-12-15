package columntypes

import (
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/transferia/transferia/pkg/abstract"
	ytschema "go.ytsaurus.tech/yt/go/schema"
)

var (
	maxDate = time.Date(2106, time.January, 1, 0, 0, 0, 0, time.UTC)
	minDate = time.Date(1970, time.January, 1, 0, 0, 0, 0, time.UTC)
)

func applyClickhouseDateBoundaries(v time.Time) interface{} {
	// TODO: take care about Date32/DateTime64
	if v.Sub(maxDate) > 0 {
		return maxDate
	}
	if v.Sub(minDate) < 0 {
		return minDate
	}
	return v
}

func restoreMultiple(val interface{}, typePrefix string) interface{} {
	s := reflect.ValueOf(val)
	if s.Kind() != reflect.Slice {
		return marshalAny(val)
	}

	vals := make([]interface{}, s.Len())
	for i := 0; i < s.Len(); i++ {
		vals[i] = s.Index(i).Interface()
	}

	return fmt.Sprintf("%v(%v)", typePrefix, joinSlice(vals))
}

func restoreTuple(val interface{}) interface{} {
	return restoreMultiple(val, "tuple")
}

func joinSlice(vals []interface{}) string {
	res := ""
	for i, val := range vals {
		if i > 0 {
			res += ", "
		}
		if s, ok := val.(string); ok {
			res = fmt.Sprintf("%v'%v'", res, s)
		} else {
			res = fmt.Sprintf("%v%v", res, val)
		}
	}
	return res
}

func marshalAny(val interface{}) interface{} {
	b, _ := json.Marshal(val)
	raw := string(b)
	if len(raw) > 0 {
		return raw
	}

	return ""
}

func Restore(column abstract.ColSchema, val interface{}) interface{} {
	switch column.DataType {
	case "any":
		if v, ok := val.(string); ok {
			return v
		}
		if val == nil {
			return nil
		}

		switch {
		case strings.HasPrefix(column.OriginalType, "ch:Array"):
			return val
		case strings.HasPrefix(column.OriginalType, "ch:Tuple"):
			return restoreTuple(val)
		default:
			return marshalAny(val)
		}
	case ytschema.TypeDatetime.String(), ytschema.TypeDate.String():
		switch v := val.(type) {
		case time.Time:
			return applyClickhouseDateBoundaries(v)
		case *time.Time:
			if v == nil {
				return v
			}
			return applyClickhouseDateBoundaries(*v)
		case float64:
			return time.Unix(int64(v), 0)
		}
	}

	result := abstract.Restore(column, val)

	switch t := result.(type) {
	case json.Number:
		floatNum, _ := t.Float64()
		return floatNum
	default:
		return t
	}
}

// BaseType strips modifiers from the given ClickHouse type, if possible
func BaseType(chType string) string {
	extType, intType := divideTypeToExtAndInt(chType)
	if extType == "Nullable" {
		chType = intType
	}

	extType, intType = divideTypeToExtAndInt(chType)
	if extType == "LowCardinality" {
		chType = intType
	}

	extType, _ = divideTypeToExtAndInt(chType)

	return extType
}

// divideTypeToExtAndInt divides the given type into the "external" and "internal" parts. If there is no internal part, this method returns the original type.
func divideTypeToExtAndInt(chType string) (extPart string, intPart string) {
	matchesRaw := chTypeWithModifierRe.FindAllStringSubmatch(chType, 2)
	if len(matchesRaw) > 0 {
		match := matchesRaw[0]
		if len(match) != 3 {
			panic(fmt.Sprintf("expression parsed '%s' does not contain three parts; actual parts: %v", chType, match))
		}
		return match[1], match[2]
	}
	return chType, ""
}

// IsCompositeType checks if type has external modifier (e.g. LowCardinality) except for Nullable.
func IsCompositeType(chType string) bool {
	extType, intType := divideTypeToExtAndInt(chType)
	if intType == "" {
		return false
	}
	if extType != "Nullable" {
		return true
	}
	_, inner := divideTypeToExtAndInt(intType)
	return inner != ""
}

var chTypeWithModifierRe *regexp.Regexp = regexp.MustCompile(`(\w*)\((.*)\)`)

// ToYtType converts a ClickHouse type using the legacy mapping.
func ToYtType(chType string) (ytType string, required bool) {
	outer, _ := divideTypeToExtAndInt(chType)
	return legacyYtBaseType(BaseType(chType)), outer != "Nullable"
}

// SourceType converts a ClickHouse source column to its transfer type.
func SourceType(chType string) (ytType string, required bool) {
	outer, inner := divideTypeToExtAndInt(chType)
	switch outer {
	case "LowCardinality":
		return SourceType(inner)
	case "Nullable":
		ytType, _ := SourceType(inner)
		return ytType, false
	case "Bool":
		return ytschema.TypeBoolean.String(), true
	default:
		return legacyYtBaseType(outer), true
	}
}

// XXX: support all types from system.data_type_families, such as Decimal, Tuple, Array, Nested, Array(Array(...))
func legacyYtBaseType(baseType string) string {
	var result ytschema.Type
	switch baseType {
	case "Date":
		result = ytschema.TypeDate
	case "DateTime":
		result = ytschema.TypeDatetime
	case "DateTime64":
		result = ytschema.TypeTimestamp
	case "Enum8", "Enum16":
		result = ytschema.TypeString
	case "FixedString":
		result = ytschema.TypeBytes
	case "Float64":
		result = ytschema.TypeFloat64
	case "Int8":
		result = ytschema.TypeInt8
	case "Int16":
		result = ytschema.TypeInt16
	case "Int32":
		result = ytschema.TypeInt32
	case "Int64":
		result = ytschema.TypeInt64
	case "IPv4", "IPv6":
		result = ytschema.TypeString
	case "String":
		result = ytschema.TypeBytes
	case "UInt8":
		result = ytschema.TypeUint8
	case "UInt16":
		result = ytschema.TypeUint16
	case "UInt32":
		result = ytschema.TypeUint32
	case "UInt64":
		result = ytschema.TypeUint64
	default:
		result = ytschema.TypeAny
	}
	return string(result)
}

func ToChType(ytType string) string {
	switch ytschema.Type(ytType) {
	case ytschema.TypeAny, ytschema.TypeBytes:
		return "String"
	case ytschema.TypeFloat64:
		return "Float64"
	case ytschema.TypeFloat32:
		return "Float32"
	case ytschema.TypeBoolean:
		return "UInt8"
	case ytschema.TypeInt8:
		return "Int8"
	case ytschema.TypeInt16:
		return "Int16"
	case ytschema.TypeInt32:
		return "Int32"
	case ytschema.TypeInt64:
		return "Int64"
	case ytschema.TypeUint8:
		return "UInt8"
	case ytschema.TypeUint16:
		return "UInt16"
	case ytschema.TypeUint32:
		return "UInt32"
	case ytschema.TypeUint64:
		return "UInt64"
	case ytschema.TypeDate:
		return "Date"
	case ytschema.TypeDatetime:
		return "DateTime"
	case ytschema.TypeTimestamp:
		return "DateTime64(6)"
	case ytschema.TypeInterval:
		return "Int64"
	default:
		return "String"
	}
}
