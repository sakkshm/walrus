package postgres

import "testing"

func TestNormalizeType(t *testing.T) {
	cases := map[string]string{
		"smallint":                       TypeSmallInt,
		"integer":                        TypeInteger,
		"bigint":                         TypeBigInt,
		"boolean":                        TypeBoolean,
		"text":                           TypeText,
		"varchar":                        TypeVarchar,
		"character varying":              TypeCharVarying,
		"character varying(50)":          TypeCharVarying,
		"character(1)":                   TypeChar,
		"character":                      TypeChar,
		"date":                           TypeDate,
		"timestamp":                      TypeTimestamp,
		"timestamp without time zone":    TypeTimestampWithoutTZ,
		"timestamp(6) without time zone": TypeTimestampWithoutTZ,
		"timestamp with time zone":       TypeTimestampWithTZ,
		"timestamp(6) with time zone":    TypeTimestampWithTZ,
		"numeric":                        TypeNumeric,
		"numeric(12,2)":                  TypeNumeric,
		"decimal":                        TypeDecimal,
		"decimal(10,2)":                  TypeDecimal,
		"double precision":               TypeDoublePrecision,
		"real":                           TypeReal,
		"json":                           TypeJSON,
		"jsonb":                          TypeJSONB,
		"uuid":                           TypeUUID,
		"bytea":                          TypeBytea,
		"inet":                           TypeInet,
		"USER-DEFINED":                   TypeUserDefined,
		"  Integer  ":                    TypeInteger,
		"NUMERIC(12,2)":                  TypeNumeric,
	}

	for in, want := range cases {
		got, err := NormalizeType(in)
		if err != nil {
			t.Errorf("NormalizeType(%q) error: %v", in, err)
			continue
		}
		if got != want {
			t.Errorf("NormalizeType(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNormalizeTypeUnsupported(t *testing.T) {
	for _, in := range []string{"", "integer[]", "text[]", "bit(8)", "interval", "my_enum", "time(3) with time zone"} {
		if got, err := NormalizeType(in); err == nil {
			t.Errorf("NormalizeType(%q) = %q, want error", in, got)
		}
	}
}
