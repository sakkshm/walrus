package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
)

type EnvVar string

const (
	EnvPGDSN   EnvVar = "WALRUS_PG_DSN"
	EnvCHDSN   EnvVar = "WALRUS_CH_DSN"
	EnvAddr    EnvVar = "WALRUS_ADDR"
	EnvDataDir EnvVar = "WALRUS_DATA_DIR"
)

type DefaultVal string

const (
	DefaultPGDSN   DefaultVal = "postgres://postgres:postgres@localhost:5432/postgres"
	DefaultCHDSN   DefaultVal = "clickhouse://default:clickhouse@localhost:9000"
	DefaultAddr    DefaultVal = "127.0.0.1:8080"
	DefaultDataDir DefaultVal = "./data"
)

type Config struct {
	PGDSN   string
	CHDSN   string
	Addr    string
	DataDir string
}

func Load() (Config, error) {
	cfg := Config{
		PGDSN:   envOr(EnvPGDSN, DefaultPGDSN),
		CHDSN:   envOr(EnvCHDSN, DefaultCHDSN),
		Addr:    envOr(EnvAddr, DefaultAddr),
		DataDir: envOr(EnvDataDir, DefaultDataDir),
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func (c Config) Validate() error {
	var errs []error

	if err := validateDSN(EnvPGDSN, c.PGDSN, "postgres", "postgresql"); err != nil {
		errs = append(errs, err)
	}
	if err := validateDSN(EnvCHDSN, c.CHDSN, "clickhouse", "http", "https"); err != nil {
		errs = append(errs, err)
	}
	if _, _, err := net.SplitHostPort(c.Addr); err != nil {
		errs = append(errs, fmt.Errorf("%s (%q) must be a valid host:port: %w", EnvAddr, c.Addr, err))
	}
	if strings.TrimSpace(c.DataDir) == "" {
		errs = append(errs, fmt.Errorf("%s cannot be empty", EnvDataDir))
	}

	return errors.Join(errs...)
}

func validateDSN(key EnvVar, raw string, allowedSchemes ...string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("%s cannot be empty", key)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid URL for %s: %w", key, err)
	}
	for _, scheme := range allowedSchemes {
		if u.Scheme == scheme && u.Host != "" {
			return nil
		}
	}
	return fmt.Errorf("%s must have a valid host and scheme (%s), got %q", key, strings.Join(allowedSchemes, "|"), raw)
}

func envOr(key EnvVar, fallback DefaultVal) string {
	if val, ok := os.LookupEnv(string(key)); ok && strings.TrimSpace(val) != "" {
		return strings.TrimSpace(val)
	}
	return string(fallback)
}