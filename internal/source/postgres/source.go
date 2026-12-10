package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Source struct {
	dsn  string
	pool *pgxpool.Pool
}

func New(dsn string) *Source {
	return &Source{
		dsn: dsn,
	}
}

func (s *Source) Open(ctx context.Context) error {
	pool, err := pgxpool.New(ctx, s.dsn)
	if err != nil {
		return fmt.Errorf("postgres connect: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return fmt.Errorf("postgres ping: %w", err)
	}

	s.pool = pool
	return nil
}

func (s *Source) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

func (s *Source) Check(ctx context.Context) (name, status, detail string) {
	name = "postgres"
	if s.pool == nil {
		return name, "error", "not connected"
	}

	var wal string
	if err := s.pool.QueryRow(ctx, "SHOW wal_level").Scan(&wal); err != nil {
		return name, "error", err.Error()
	}

	// wal_level=logical needed for CDC
	if wal != "logical" {
		return name, "error", "wal_level = " + wal + " (need logical)"
	}

	return name, "ok", "wal_level = " + wal
}
