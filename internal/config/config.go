// Package config reads the settings of the relay from the environment.
package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/eric861129/Golang-Project/internal/dispatch"
	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/secretbox"
)

// Prefix starts the name of every variable.
const Prefix = "HOOKRELAY_"

const minAPIKeyLength = 16

// Config holds all settings.
type Config struct {
	DatabaseURL string
	// DatabaseMaxConns limits the connection pool. The driver's default is the
	// number of CPUs, which is far too low here: workers wait for commits, not
	// for the CPU, and PostgreSQL can flush concurrent commits together.
	DatabaseMaxConns int
	EncryptionKey    []byte
	APIKeys          []string

	HTTPAddr string // public API
	OpsAddr  string // health, metrics and profiling; keep it private
	LogLevel slog.Level

	// AllowInsecureTargets permits plain HTTP and private addresses as
	// endpoint URLs. It turns off the SSRF protection: development only.
	AllowInsecureTargets bool

	Dispatch        dispatch.Config
	Retry           domain.RetryPolicy
	DeliveryTTL     time.Duration
	ShutdownTimeout time.Duration // for API requests still running
}

// Default returns the settings used for everything that is not configured.
func Default() Config {
	return Config{
		DatabaseMaxConns: 24,
		HTTPAddr:         ":8080",
		OpsAddr:          "127.0.0.1:9090",
		Dispatch: dispatch.Config{
			Concurrency:         64,
			EndpointConcurrency: 16,
			PollInterval:        500 * time.Millisecond,
			SendTimeout:         15 * time.Second,
			Lease:               time.Minute,
			DrainTimeout:        20 * time.Second,
			BreakerThreshold:    5,
			BreakerCooldown:     30 * time.Second,
		},
		// About a day of retries: 5s, 10s, 20s, and so on up to every 6h.
		Retry:           domain.RetryPolicy{MaxAttempts: 15, BaseDelay: 5 * time.Second, MaxDelay: 6 * time.Hour},
		DeliveryTTL:     72 * time.Hour,
		ShutdownTimeout: 10 * time.Second,
	}
}

// Load reads the environment through getenv. It reports all problems at
// once, so that a new deployment does not have to find them one by one.
func Load(getenv func(string) string) (Config, error) {
	cfg := Default()
	r := reader{getenv: getenv}

	cfg.DatabaseURL = r.required("DATABASE_URL")
	parse(&r, "DATABASE_MAX_CONNS", &cfg.DatabaseMaxConns, strconv.Atoi)
	cfg.EncryptionKey = r.key("ENCRYPTION_KEY")
	cfg.APIKeys = r.apiKeys("API_KEYS")
	parse(&r, "HTTP_ADDR", &cfg.HTTPAddr, asString)
	parse(&r, "OPS_ADDR", &cfg.OpsAddr, asString)
	parse(&r, "LOG_LEVEL", &cfg.LogLevel, asLevel)
	parse(&r, "ALLOW_INSECURE_TARGETS", &cfg.AllowInsecureTargets, strconv.ParseBool)

	parse(&r, "CONCURRENCY", &cfg.Dispatch.Concurrency, strconv.Atoi)
	parse(&r, "ENDPOINT_CONCURRENCY", &cfg.Dispatch.EndpointConcurrency, strconv.Atoi)
	parse(&r, "POLL_INTERVAL", &cfg.Dispatch.PollInterval, time.ParseDuration)
	parse(&r, "SEND_TIMEOUT", &cfg.Dispatch.SendTimeout, time.ParseDuration)
	parse(&r, "LEASE", &cfg.Dispatch.Lease, time.ParseDuration)
	parse(&r, "DRAIN_TIMEOUT", &cfg.Dispatch.DrainTimeout, time.ParseDuration)
	parse(&r, "BREAKER_THRESHOLD", &cfg.Dispatch.BreakerThreshold, strconv.Atoi)
	parse(&r, "BREAKER_COOLDOWN", &cfg.Dispatch.BreakerCooldown, time.ParseDuration)

	parse(&r, "MAX_ATTEMPTS", &cfg.Retry.MaxAttempts, strconv.Atoi)
	parse(&r, "RETRY_BASE_DELAY", &cfg.Retry.BaseDelay, time.ParseDuration)
	parse(&r, "RETRY_MAX_DELAY", &cfg.Retry.MaxDelay, time.ParseDuration)
	parse(&r, "DELIVERY_TTL", &cfg.DeliveryTTL, time.ParseDuration)
	parse(&r, "SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout, time.ParseDuration)

	if err := cfg.Dispatch.Validate(); err != nil {
		r.errs = append(r.errs, err)
	}
	if cfg.Retry.MaxAttempts < 1 || cfg.Retry.BaseDelay <= 0 || cfg.Retry.MaxDelay < cfg.Retry.BaseDelay {
		r.errs = append(r.errs, errors.New("retry settings need at least 1 attempt and 0 < base delay <= max delay"))
	}
	if cfg.DatabaseMaxConns < 2 || cfg.DatabaseMaxConns > 1000 {
		r.errs = append(r.errs, errors.New("database max conns must be between 2 and 1000"))
	}
	if cfg.DeliveryTTL <= 0 {
		r.errs = append(r.errs, errors.New("delivery TTL must be positive"))
	}
	return cfg, errors.Join(r.errs...)
}

type reader struct {
	getenv func(string) string
	errs   []error
}

// fail records a problem. It never includes the value, which may be secret.
func (r *reader) fail(name, problem string) {
	r.errs = append(r.errs, fmt.Errorf("%s%s %s", Prefix, name, problem))
}

func (r *reader) required(name string) string {
	v := r.getenv(Prefix + name)
	if v == "" {
		r.fail(name, "is required")
	}
	return v
}

func (r *reader) key(name string) []byte {
	v := r.required(name)
	if v == "" {
		return nil
	}
	key, err := base64.StdEncoding.DecodeString(v)
	if err != nil || len(key) != secretbox.KeySize {
		r.fail(name, fmt.Sprintf("must be %d bytes in base64", secretbox.KeySize))
	}
	return key
}

func (r *reader) apiKeys(name string) []string {
	v := r.required(name)
	if v == "" {
		return nil
	}
	var keys []string
	for key := range strings.SplitSeq(v, ",") {
		key = strings.TrimSpace(key)
		if len(key) < minAPIKeyLength {
			r.fail(name, fmt.Sprintf("must be a comma separated list of keys with at least %d characters", minAPIKeyLength))
			return nil
		}
		keys = append(keys, key)
	}
	return keys
}

// parse overwrites into when the variable is set.
func parse[T any](r *reader, name string, into *T, convert func(string) (T, error)) {
	v := r.getenv(Prefix + name)
	if v == "" {
		return
	}
	parsed, err := convert(v)
	if err != nil {
		r.fail(name, "has an invalid value")
		return
	}
	*into = parsed
}

func asString(s string) (string, error) { return s, nil }

func asLevel(s string) (level slog.Level, err error) {
	err = level.UnmarshalText([]byte(s))
	return level, err
}
