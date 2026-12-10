package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

var ErrTableNotFound = errors.New("table not found")

type Table struct {
	Schema     string   `json:"schema"`
	Name       string   `json:"name"`
	Columns    []Column `json:"columns"`
	PrimaryKey []string `json:"primary_key"`
}

type Column struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	FormatType string `json:"formatType"`
	Nullable   bool   `json:"nullable"`
}

func (s *Source) Catalog(ctx context.Context, table string) (Table, error) {
	if s.pool == nil {
		return Table{}, fmt.Errorf("postgres: not connected")
	}
	schema, name := splitTable(table)

	rows, err := s.pool.Query(ctx, `
		SELECT a.attname, format_type(a.atttypid, a.atttypmod), NOT a.attnotnull
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2 
		AND a.attnum > 0 AND NOT a.attisdropped 
		AND c.relkind IN ('r', 'p')
		ORDER BY a.attnum`,
		schema, name)
	if err != nil {
		return Table{}, fmt.Errorf("postgres catalog %s.%s: %w", schema, name, err)
	}
	defer rows.Close()

	t := Table{Schema: schema, Name: name, PrimaryKey: []string{}}
	for rows.Next() {
		var c Column
		if err := rows.Scan(&c.Name, &c.FormatType, &c.Nullable); err != nil {
			return Table{}, fmt.Errorf("postgres catalog scan: %w", err)
		}
		
		c.Type, err = NormalizeType(c.FormatType)
		if err != nil {
			return Table{}, err
		}

		t.Columns = append(t.Columns, c)
	}
	if err := rows.Err(); err != nil {
		return Table{}, fmt.Errorf("postgres catalog rows: %w", err)
	}
	if len(t.Columns) == 0 {
		return Table{}, fmt.Errorf("%w: %s.%s", ErrTableNotFound, schema, name)
	}

	pkRows, err := s.pool.Query(ctx, `
		SELECT a.attname
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
		WHERE n.nspname = $1 AND c.relname = $2 AND i.indisprimary
		ORDER BY array_position(i.indkey, a.attnum)`,
		schema, name)

	if err != nil {
		return Table{}, fmt.Errorf("postgres catalog pk %s.%s: %w", schema, name, err)
	}
	defer pkRows.Close()

	for pkRows.Next() {
		var col string
		if err := pkRows.Scan(&col); err != nil {
			return Table{}, fmt.Errorf("postgres catalog pk scan: %w", err)
		}
		t.PrimaryKey = append(t.PrimaryKey, col)
	}
	if err := pkRows.Err(); err != nil {
		return Table{}, fmt.Errorf("postgres catalog pk rows: %w", err)
	}

	return t, nil
}

func splitTable(table string) (schema, name string) {
	parts := strings.SplitN(table, ".", 2)
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return "public", table
}
