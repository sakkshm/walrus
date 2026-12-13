package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/sakkshm/walrus/internal/config"
	"github.com/sakkshm/walrus/internal/daemon"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("load config", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	eng, err := newEngine(ctx, cfg)
	if err != nil {
		slog.Error("init engine", "err", err)
		os.Exit(1)
	}
	defer eng.Close()

	srv := daemon.New(cfg, eng.Source, eng.Checkers()...)
	slog.Info("daemon listening", "addr", cfg.Addr)
	if err := srv.Serve(ctx); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}
	slog.Info("daemon stopped")
}
