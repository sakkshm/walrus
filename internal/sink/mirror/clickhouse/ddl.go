package clickhouse

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/sakkshm/walrus/internal/source/postgres"
)

// Base Postgres type name -> ClickHouse type name.
var pgToCH = map[string]string{
	postgres.TypeSmallInt:           TypeInt16,
	postgres.TypeInteger:            TypeInt32,
	postgres.TypeBigInt:             TypeInt64,
	postgres.TypeSerial:             TypeInt32,
	postgres.TypeBigSerial:          TypeInt64,
	postgres.TypeBoolean:            TypeBool,
	postgres.TypeText:               TypeString,
	postgres.TypeVarchar:            TypeString,
	postgres.TypeCharVarying:        TypeString,
	postgres.TypeChar:               TypeString,
	postgres.TypeDate:               TypeDate,
	postgres.TypeTimestamp:          TypeDateTime,
	postgres.TypeTimestampWithoutTZ: TypeDateTime,
	postgres.TypeTimestampWithTZ:    TypeDateTime,
	postgres.TypeDoublePrecision:    TypeFloat64,
	postgres.TypeReal:               TypeFloat32,
	postgres.TypeJSON:               TypeString,
	postgres.TypeJSONB:              TypeString,
	postgres.TypeUUID:               TypeUUID,
	postgres.TypeBytea:              TypeUUID,
	postgres.TypeInet:               TypeString,
	postgres.TypeUserDefined:        TypeString,
}

func CHType(col postgres.Column, nullable bool) (string, error) {
	if col.Type == postgres.TypeNumeric || col.Type == postgres.TypeDecimal {
		ch, err := decimalType(col.FormatType)
		if err != nil {
			return "", err
		}
		if nullable {
			return "Nullable(" + ch + ")", nil
		}
		return ch, nil
	}

	ch, ok := pgToCH[col.Type]
	if !ok {
		return "", fmt.Errorf("unsupported postgres type %q", col.FormatType)
	}
	if nullable {
		return "Nullable(" + ch + ")", nil
	}
	return ch, nil
}

// decimalType maps numeric/decimal FormatType to Decimal(p,s).
// Bare numeric/decimal defaults to Decimal(12,2).
func decimalType(formatType string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(formatType))
	i := strings.IndexByte(s, '(')
	if i < 0 {
		return "Decimal(12,2)", nil
	}
	j := strings.IndexByte(s[i:], ')')
	if j < 0 {
		return "", fmt.Errorf("unsupported postgres type %q", formatType)
	}
	parts := strings.Split(s[i+1:i+j], ",")
	nums := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			return "", fmt.Errorf("unsupported postgres type %q", formatType)
		}
		nums = append(nums, n)
	}
	var p, sc int
	switch len(nums) {
	case 1:
		p, sc = nums[0], 0
	case 2:
		p, sc = nums[0], nums[1]
	default:
		return "", fmt.Errorf("unsupported postgres type %q", formatType)
	}
	if p < 1 || p > 76 || sc < 0 || sc > p {
		return "", fmt.Errorf("unsupported postgres type %q", formatType)
	}
	return fmt.Sprintf("%s(%d,%d)", TypeDecimal, p, sc), nil
}

func GenerateDDL(t postgres.Table) (string, error) {
	if len(t.PrimaryKey) == 0 {
		return "", fmt.Errorf("table %s.%s has no primary key", t.Schema, t.Name)
	}

	pk := make(map[string]bool, len(t.PrimaryKey))
	for _, k := range t.PrimaryKey {
		pk[k] = true
	}

	cols := make([]string, 0, len(t.Columns)+2)
	for _, c := range t.Columns {
		chType, err := CHType(c, c.Nullable && !pk[c.Name])
		if err != nil {
			return "", fmt.Errorf("table %s.%s column %s: %w", t.Schema, t.Name, c.Name, err)
		}
		cols = append(cols, fmt.Sprintf("\t`%s` %s", c.Name, chType))
	}
	cols = append(cols, "\t`_lsn` UInt64", "\t`_is_deleted` UInt8")

	orderBy := make([]string, 0, len(t.PrimaryKey))
	for _, k := range t.PrimaryKey {
		orderBy = append(orderBy, "`"+k+"`")
	}

	name := t.Schema + "_" + t.Name
	ddl := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS `%s` (\n%s\n) ENGINE = ReplacingMergeTree(_lsn)\nORDER BY (%s)",
		name,
		strings.Join(cols, ",\n"),
		strings.Join(orderBy, ", "),
	)
	return ddl, nil
}
