package clickhouse

import (
	"context"
	"fmt"

	"github.com/ClickHouse/clickhouse-go/v2"
)

type Sink struct {
	dsn  string
	conn clickhouse.Conn
}

func New(dsn string) *Sink {
	return &Sink{
		dsn: dsn,
	}
}

func (s *Sink) Open(ctx context.Context) error {
	opts, err := clickhouse.ParseDSN(s.dsn)
	if err != nil {
		return fmt.Errorf("clickhouse dsn: %w", err)
	}

	conn, err := clickhouse.Open(opts)
	if err != nil {
		return fmt.Errorf("clickhouse open: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		_ = conn.Close()
		return fmt.Errorf("clickhouse ping: %w", err)
	}
	s.conn = conn
	return nil
}

func (s *Sink) Close() {
	if s.conn != nil {
		_ = s.conn.Close()
	}
}

func (s *Sink) Check(ctx context.Context) (name, status, detail string) {
	name = "clickhouse"
	if s.conn == nil {
		return name, "error", "not connected"
	}
	if err := s.conn.Ping(ctx); err != nil {
		return name, "error", err.Error()
	}
	return name, "ok", ""
}
