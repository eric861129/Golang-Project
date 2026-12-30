// Command hookrelay runs the webhook delivery service.
//
//	hookrelay              serve the API and dispatch deliveries
//	hookrelay healthcheck  exit 0 when a running instance is ready
//
// Settings come from HOOKRELAY_ environment variables, see .env.example.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/eric861129/Golang-Project/internal/app"
	"github.com/eric861129/Golang-Project/internal/config"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Getenv, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "hookrelay:", err)
		os.Exit(1)
	}
}

// run is main without global state, so that tests can call it.
func run(ctx context.Context, args []string, getenv func(string) string, logs io.Writer) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal restore the default behaviour, so that a second
	// one ends a shutdown that takes too long.
	context.AfterFunc(ctx, stop)

	if len(args) == 1 && args[0] == "healthcheck" {
		return healthcheck(ctx, getenv)
	}
	if len(args) > 0 {
		return fmt.Errorf("unknown arguments %q", args)
	}

	cfg, err := config.Load(getenv)
	if err != nil {
		return fmt.Errorf("invalid configuration:\n%w", err)
	}
	log := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: cfg.LogLevel}))
	relay, err := app.New(ctx, cfg, log)
	if err != nil {
		return err
	}
	return relay.Run(ctx)
}

// healthcheck exists because the container image has no shell and no curl.
func healthcheck(ctx context.Context, getenv func(string) string) error {
	addr := getenv(config.Prefix + "OPS_ADDR")
	if addr == "" {
		addr = config.Default().OpsAddr
	}
	if addr[0] == ':' {
		addr = "127.0.0.1" + addr
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/readyz", http.NoBody)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return errors.New("not ready")
	}
	return nil
}
