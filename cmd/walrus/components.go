package main

import (
	"context"

	"github.com/sakkshm/walrus/internal/config"
	"github.com/sakkshm/walrus/internal/pipeline"
)

func newEngine(ctx context.Context, cfg config.Config) (*pipeline.Engine, error) {
	return pipeline.Build(ctx,
		"postgres", cfg.PGDSN,
		map[string]string{
			"clickhouse": cfg.CHDSN,
		},
	)
}
