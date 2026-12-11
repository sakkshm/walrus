package clickhouse

import (
	"strings"
	"testing"

	"github.com/sakkshm/walrus/internal/source/postgres"
)

func TestCHType(t *testing.T) {
	cases := []struct {
		name string
		col  postgres.Column
		nul  bool
		want string
	}{
		{"int", postgres.Column{Type: "integer", FormatType: "integer"}, false, "Int32"},
		{"bigint", postgres.Column{Type: "bigint", FormatType: "bigint"}, false, "Int64"},
		{"nullable text", postgres.Column{Type: "text", FormatType: "text"}, true, "Nullable(String)"},
		{"bool", postgres.Column{Type: "boolean", FormatType: "boolean"}, false, "Bool"},
		{"timestamptz", postgres.Column{Type: "timestamp with time zone", FormatType: "timestamp with time zone"}, false, "DateTime"},
		{"uuid", postgres.Column{Type: "uuid", FormatType: "uuid"}, false, "UUID"},
		{"numeric params", postgres.Column{Type: "numeric", FormatType: "numeric(12,2)"}, false, "Decimal(12,2)"},
		{"numeric bare", postgres.Column{Type: "numeric", FormatType: "numeric"}, false, "Decimal(12,2)"},
		{"decimal nullable", postgres.Column{Type: "decimal", FormatType: "decimal(10,0)"}, true, "Nullable(Decimal(10,0))"},
	}
	for _, c := range cases {
		got, err := CHType(c.col, c.nul)
		if err != nil {
			t.Errorf("%s: CHType error: %v", c.name, err)
			continue
		}
		if got != c.want {
			t.Errorf("%s: CHType = %q, want %q", c.name, got, c.want)
		}
	}
}

func TestCHTypeUnsupported(t *testing.T) {
	_, err := CHType(postgres.Column{Type: "xid", FormatType: "xid"}, false)
	if err == nil {
		t.Error("CHType(xid) = nil, want error")
	}
	_, err = CHType(postgres.Column{Type: "numeric", FormatType: "numeric(100,2)"}, false)
	if err == nil {
		t.Error("CHType(numeric(100,2)) = nil, want error")
	}
}

func ordersTable() postgres.Table {
	return postgres.Table{
		Schema: "public",
		Name:   "orders",
		Columns: []postgres.Column{
			{Name: "id", Type: "bigint", FormatType: "bigint"},
			{Name: "customer", Type: "text", FormatType: "text"},
			{Name: "amount", Type: "numeric", FormatType: "numeric(12,2)", Nullable: true},
		},
		PrimaryKey: []string{"id"},
	}
}

func TestGenerateDDL(t *testing.T) {
	ddl, err := GenerateDDL(ordersTable())
	if err != nil {
		t.Fatalf("GenerateDDL error: %v", err)
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS `public_orders`",
		"`id` Int64",
		"`customer` String",
		"`amount` Nullable(Decimal(12,2))",
		"`_lsn` UInt64",
		"`_is_deleted` UInt8",
		"ENGINE = ReplacingMergeTree(_lsn)",
		"ORDER BY (`id`)",
	} {
		if !strings.Contains(ddl, want) {
			t.Errorf("DDL missing %q:\n%s", want, ddl)
		}
	}
}

func TestGenerateDDLNoPK(t *testing.T) {
	ta := ordersTable()
	ta.PrimaryKey = nil
	if _, err := GenerateDDL(ta); err == nil {
		t.Error("GenerateDDL(no PK) = nil, want error")
	}
}

func TestGenerateDDLPkNotNullable(t *testing.T) {
	ta := ordersTable()
	ta.Columns[0].Nullable = true // PK must stay non-nullable
	ddl, err := GenerateDDL(ta)
	if err != nil {
		t.Fatalf("GenerateDDL error: %v", err)
	}
	if !strings.Contains(ddl, "`id` Int64,") && !strings.Contains(ddl, "`id` Int64\n") {
		t.Errorf("PK wrapped in Nullable:\n%s", ddl)
	}
}
