package pipeline

import (
	"context"
	"fmt"
	"sort"

	"github.com/sakkshm/walrus/internal/daemon"
	"github.com/sakkshm/walrus/internal/sink/mirror/clickhouse"
	"github.com/sakkshm/walrus/internal/source/postgres"
)

type sink interface {
	daemon.Checker
	Open(context.Context) error
	Close()
}

type sourceFactory func(dsn string) *postgres.Source
type sinkFactory func(dsn string) sink

var sourceFactories = map[string]sourceFactory{
	"postgres": func(dsn string) *postgres.Source {
		return postgres.New(dsn)
	},
}

var sinkFactories = map[string]sinkFactory{
	"clickhouse": func(dsn string) sink {
		return clickhouse.New(dsn)
	},
}

type Engine struct {
	Source *postgres.Source
	Sinks  []sink
}

func Build(ctx context.Context, sourceName, sourceDSN string, sinkDSNs map[string]string) (*Engine, error) {
	srcFn, ok := sourceFactories[sourceName]
	if !ok {
		return nil, fmt.Errorf("unknown source %q (available: %s)", sourceName, availableSources())
	}

	names := make([]string, 0, len(sinkDSNs))
	for name := range sinkDSNs {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		if _, ok := sinkFactories[name]; !ok {
			return nil, fmt.Errorf("unknown sink %q (available: %s)", name, availableSinks())
		}
	}

	src := srcFn(sourceDSN)
	if err := src.Open(ctx); err != nil {
		return nil, err
	}
	e := &Engine{Source: src}

	for _, name := range names {
		s := sinkFactories[name](sinkDSNs[name])
		if err := s.Open(ctx); err != nil {
			e.Close()
			return nil, err
		}
		e.Sinks = append(e.Sinks, s)
	}

	return e, nil
}

func (e *Engine) Checkers() []daemon.Checker {
	out := make([]daemon.Checker, 0, 1+len(e.Sinks))
	out = append(out, e.Source)
	for _, s := range e.Sinks {
		out = append(out, s)
	}
	return out
}

func (e *Engine) Close() {
	for _, s := range e.Sinks {
		s.Close()
	}
	if e.Source != nil {
		e.Source.Close()
	}
}

func availableSources() string {
	names := make([]string, 0, len(sourceFactories))
	for name := range sourceFactories {
		names = append(names, name)
	}
	sort.Strings(names)
	return fmt.Sprintf("%v", names)
}

func availableSinks() string {
	names := make([]string, 0, len(sinkFactories))
	for name := range sinkFactories {
		names = append(names, name)
	}
	sort.Strings(names)
	return fmt.Sprintf("%v", names)
}
