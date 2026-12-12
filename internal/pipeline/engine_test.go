package pipeline

import (
	"context"
	"strings"
	"testing"
)

// Unknown names fail before any connection is opened, so no DB needed.
func TestBuildUnknownSource(t *testing.T) {
	_, err := Build(context.Background(), "mysql", "dsn", nil)
	if err == nil {
		t.Fatal("Build(mysql) = nil, want error")
	}
	if !strings.Contains(err.Error(), `unknown source "mysql"`) || !strings.Contains(err.Error(), "postgres") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestBuildUnknownSink(t *testing.T) {
	_, err := Build(context.Background(), "postgres", "postgres://127.0.0.1:1/postgres", map[string]string{"redis": "x"})
	if err == nil {
		t.Fatal("Build(redis) = nil, want error")
	}
	if !strings.Contains(err.Error(), `unknown sink "redis"`) || !strings.Contains(err.Error(), "clickhouse") {
		t.Fatalf("unexpected error: %v", err)
	}
}
