package postgres

import (
	"fmt"
	"strings"
)

// Supported Postgres type names as returned by format_type().
const (
	TypeSmallInt           = "smallint"
	TypeInteger            = "integer"
	TypeBigInt             = "bigint"
	TypeSerial             = "serial"
	TypeBigSerial          = "bigserial"
	TypeBoolean            = "boolean"
	TypeText               = "text"
	TypeVarchar            = "varchar"
	TypeCharVarying        = "character varying"
	TypeChar               = "char"
	TypeDate               = "date"
	TypeTimestamp          = "timestamp"
	TypeTimestampWithoutTZ = "timestamp without time zone"
	TypeTimestampWithTZ    = "timestamp with time zone"
	TypeNumeric            = "numeric"
	TypeDecimal            = "decimal"
	TypeDoublePrecision    = "double precision"
	TypeReal               = "real"
	TypeJSON               = "json"
	TypeJSONB              = "jsonb"
	TypeUUID               = "uuid"
	TypeBytea              = "bytea"
	TypeInet               = "inet"
	TypeUserDefined        = "USER-DEFINED"
)

// NormalizeType maps format_type() output to a base Type* constant.
// Parameterized forms are stripped to their base type.
func NormalizeType(formatType string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(formatType))
	if s == "" {
		return "", fmt.Errorf("postgres type: empty")
	}

	if strings.HasPrefix(s, "timestamp(") {
		if strings.HasSuffix(s, "with time zone") {
			s = TypeTimestampWithTZ
		} else if strings.HasSuffix(s, "without time zone") {
			s = TypeTimestampWithoutTZ
		}
	} else if i := strings.IndexByte(s, '('); i >= 0 {
		s = strings.TrimSpace(s[:i])
	}

	if s == "character" {
		s = TypeChar
	}
	if s == "user-defined" {
		return TypeUserDefined, nil
	}

	switch s {
	case TypeSmallInt, TypeInteger, TypeBigInt, TypeSerial, TypeBigSerial,
		TypeBoolean, TypeText, TypeVarchar, TypeCharVarying, TypeChar,
		TypeDate, TypeTimestamp, TypeTimestampWithoutTZ, TypeTimestampWithTZ,
		TypeNumeric, TypeDecimal, TypeDoublePrecision, TypeReal,
		TypeJSON, TypeJSONB, TypeUUID, TypeBytea, TypeInet:
		return s, nil
	default:
		return "", fmt.Errorf("unsupported postgres type %q", formatType)
	}
}
