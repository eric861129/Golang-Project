// Package app assembles the relay and manages its life cycle. All
// dependencies are wired by hand here and nowhere else.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/eric861129/Golang-Project/internal/config"
	"github.com/eric861129/Golang-Project/internal/dispatch"
	"github.com/eric861129/Golang-Project/internal/httpapi"
	"github.com/eric861129/Golang-Project/internal/httpsender"
	"github.com/eric861129/Golang-Project/internal/metrics"
	"github.com/eric861129/Golang-Project/internal/postgres"
	"github.com/eric861129/Golang-Project/internal/relay"
	"github.com/eric861129/Golang-Project/internal/safehttp"
	"github.com/eric861129/Golang-Project/internal/secretbox"
)

// App is one running instance of the relay.
type App struct {
	cfg        config.Config
	log        *slog.Logger
	pool       *pgxpool.Pool
	dispatcher *dispatch.Dispatcher
	api, ops   *server
}

// New connects to the database, applies migrations and opens the listeners.
// The caller must call Run, which also releases everything New acquired.
func New(ctx context.Context, cfg config.Config, log *slog.Logger) (_ *App, err error) {
	box, err := secretbox.New(cfg.EncryptionKey)
	if err != nil {
		return nil, err
	}
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database URL: %w", err)
	}
	poolConfig.MaxConns = int32(cfg.DatabaseMaxConns) //nolint:gosec // config.Load limits it to 1000
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("connect to database: %w", err)
	}
	defer func() {
		if err != nil {
			pool.Close()
		}
	}()
	if err := postgres.Migrate(ctx, pool); err != nil {
		return nil, fmt.Errorf("migrate database: %w", err)
	}
	if cfg.AllowInsecureTargets {
		log.Warn("SSRF protection is off, endpoints may point to private addresses")
	}

	store := postgres.NewStore(pool, box)
	meter := metrics.New()
	sender := httpsender.New(safehttp.NewClient(cfg.AllowInsecureTargets))
	dispatcher, err := dispatch.New(cfg.Dispatch, cfg.Retry, store, sender, meter, log)
	if err != nil {
		return nil, err
	}
	meter.WatchCircuits(dispatcher.OpenCircuits)
	meter.WatchQueue(store.Stats, log)
	service := relay.NewService(store, dispatcher.Wake, cfg.DeliveryTTL, cfg.AllowInsecureTargets)

	api, err := listen(ctx, cfg.HTTPAddr, httpapi.New(service, cfg.APIKeys, meter, log))
	if err != nil {
		return nil, err
	}
	ops, err := listen(ctx, cfg.OpsAddr, opsHandler(store.Ping, meter.Handler()))
	if err != nil {
		_ = api.listener.Close()
		return nil, err
	}
	return &App{cfg: cfg, log: log, pool: pool, dispatcher: dispatcher, api: api, ops: ops}, nil
}

// APIAddr returns the address the API listens on.
func (a *App) APIAddr() string { return a.api.listener.Addr().String() }

// OpsAddr returns the address of the health and metrics server.
func (a *App) OpsAddr() string { return a.ops.listener.Addr().String() }

// Run serves until ctx is canceled or a component fails, then shuts all
// components down gracefully.
func (a *App) Run(ctx context.Context) error {
	defer a.pool.Close()
	a.log.Info("relay started", "api", a.APIAddr(), "ops", a.OpsAddr())

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return a.api.run(ctx, a.cfg.ShutdownTimeout) })
	group.Go(func() error { return a.ops.run(ctx, a.cfg.ShutdownTimeout) })
	group.Go(func() error { return a.dispatcher.Run(ctx) })
	err := group.Wait()
	a.log.Info("relay stopped")
	return err
}

type server struct {
	http     *http.Server
	listener net.Listener
}

func listen(ctx context.Context, addr string, handler http.Handler) (*server, error) {
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	return &server{
		listener: listener,
		http: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 5 * time.Second, // against slow clients
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      60 * time.Second, // a CPU profile takes 30s
			IdleTimeout:       2 * time.Minute,
		},
	}, nil
}

func (s *server) run(ctx context.Context, shutdownTimeout time.Duration) error {
	failed := make(chan error, 1)
	go func() { failed <- s.http.Serve(s.listener) }()

	select {
	case err := <-failed:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := s.http.Shutdown(ctx); err != nil {
		return errors.Join(fmt.Errorf("shut down server: %w", err), s.http.Close())
	}
	return nil
}

// opsHandler serves operators. It has no authentication, so its address must
// not be reachable from outside.
func opsHandler(ping func(context.Context) error, metricsHandler http.Handler) http.Handler {
	mux := http.NewServeMux()
	// Liveness must not depend on the database: restarting the relay does not
	// repair a database.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := ping(ctx); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("GET /metrics", metricsHandler)
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return mux
}
