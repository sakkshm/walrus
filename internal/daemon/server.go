package daemon

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/sakkshm/walrus/internal/config"
	"github.com/sakkshm/walrus/internal/source/postgres"
)

type CheckResult struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

type Checker interface {
	Check(ctx context.Context) (name, status, detail string)
}

type Server struct {
	cfg      config.Config
	source   *postgres.Source
	checkers []Checker
}

func New(cfg config.Config, source *postgres.Source, checkers ...Checker) *Server {
	return &Server{
		cfg:      cfg,
		source:   source,
		checkers: checkers,
	}
}

func (s *Server) Serve(ctx context.Context) error {
	srv := &http.Server{
		Addr:    s.cfg.Addr,
		Handler: s.Handler(),
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if err == http.ErrServerClosed {
			return nil
		}

		return err

	case <-ctx.Done():

		slog.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		return srv.Shutdown(shutdownCtx)
	}
}
