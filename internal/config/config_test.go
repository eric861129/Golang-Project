package config_test

import (
	"encoding/base64"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/eric861129/Golang-Project/internal/config"
)

func load(overrides map[string]string) (config.Config, error) {
	env := map[string]string{
		"DATABASE_URL":   "postgres://localhost/relay",
		"ENCRYPTION_KEY": base64.StdEncoding.EncodeToString(make([]byte, 32)),
		"API_KEYS":       "first-key-0123456789, second-key-0123456789",
	}
	for k, v := range overrides {
		env[k] = v
	}
	return config.Load(func(name string) string { return env[strings.TrimPrefix(name, config.Prefix)] })
}

func TestLoad(t *testing.T) {
	t.Parallel()
	cfg, err := load(map[string]string{"SEND_TIMEOUT": "3s", "LOG_LEVEL": "warn", "CONCURRENCY": "7"})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.APIKeys) != 2 || cfg.APIKeys[1] != "second-key-0123456789" {
		t.Errorf("APIKeys = %q", cfg.APIKeys)
	}
	if cfg.Dispatch.SendTimeout != 3*time.Second || cfg.LogLevel != slog.LevelWarn || cfg.Dispatch.Concurrency != 7 {
		t.Errorf("overrides were not applied: %+v", cfg)
	}
	if cfg.Dispatch.Lease != config.Default().Dispatch.Lease {
		t.Errorf("Lease = %v, want the default", cfg.Dispatch.Lease)
	}
}

func TestLoadReportsEveryProblemWithoutValues(t *testing.T) {
	t.Parallel()
	_, err := load(map[string]string{
		"DATABASE_URL": "", "ENCRYPTION_KEY": "c2VjcmV0LXZhbHVl", "API_KEYS": "short",
		"CONCURRENCY": "many", "DELIVERY_TTL": "0s",
	})
	if err == nil {
		t.Fatal("Load accepted an invalid environment")
	}
	for _, want := range []string{"DATABASE_URL", "ENCRYPTION_KEY", "API_KEYS", "CONCURRENCY", "TTL"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "c2VjcmV0LXZhbHVl") || strings.Contains(err.Error(), "short") {
		t.Errorf("error repeats a secret value: %v", err)
	}
}

func TestLoadRejectsLeaseShorterThanAnAttempt(t *testing.T) {
	t.Parallel()
	if _, err := load(map[string]string{"SEND_TIMEOUT": "30s", "LEASE": "30s"}); err == nil || !strings.Contains(err.Error(), "lease") {
		t.Errorf("err = %v, want a complaint about the lease", err)
	}
}
