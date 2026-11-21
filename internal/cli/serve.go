package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/nvimq/shipyard/internal/api"
	"github.com/nvimq/shipyard/internal/auth"
	"github.com/nvimq/shipyard/internal/config"
	"github.com/nvimq/shipyard/internal/gate"
	"github.com/nvimq/shipyard/internal/metrics"
	"github.com/nvimq/shipyard/internal/retry"
	"github.com/nvimq/shipyard/internal/store"
	"github.com/nvimq/shipyard/internal/target"
	"github.com/nvimq/shipyard/internal/worker"
)

func configFlag(cmd *cobra.Command, p *string) {
	cmd.Flags().StringVarP(p, "config", "c", envOr("SHIPYARD_CONFIG", "shipyard.yaml"), "config file (env SHIPYARD_CONFIG)")
}

// connect opens the database, waiting up to a minute for it to come up so
// that server and worker survive starting before PostgreSQL.
func connect(ctx context.Context, url string, log *slog.Logger) (*store.Store, error) {
	st, err := store.Open(ctx, url)
	if err != nil {
		return nil, err
	}
	err = retry.Do(ctx, retry.Policy{Attempts: 12, Initial: time.Second, Max: 10 * time.Second},
		func(error) bool { return true },
		func(n int, d time.Duration, err error) {
			log.Warn("database not reachable yet", "attempt", n, "retry_in", d.Round(time.Millisecond).String(), "error", err)
		},
		st.Ping)
	if err != nil {
		st.Close()
		return nil, fmt.Errorf("database unreachable: %w", err)
	}
	return st, nil
}

// serveHTTP runs srv until ctx is done, then shuts it down gracefully.
func serveHTTP(ctx context.Context, srv *http.Server, timeout time.Duration, log *slog.Logger) error {
	errc := make(chan error, 1)
	go func() {
		log.Info("http listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
		close(errc)
	}()
	select {
	case err := <-errc:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}
	log.Info("shutting down http server", "timeout", timeout)
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return fmt.Errorf("http shutdown: %w", err)
	}
	return <-errc
}

func signalContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
}

func newServerCmd() *cobra.Command {
	var cfgPath string
	cmd := &cobra.Command{
		Use:   "server",
		Short: "Run the REST API and status page",
		RunE: func(cmd *cobra.Command, _ []string) error {
			log := newLogger(cmd.ErrOrStderr()).With("component", "server")
			cfg, err := config.Load(cfgPath)
			if err != nil {
				return err
			}
			ctx, stop := signalContext(cmd.Context())
			defer stop()

			st, err := connect(ctx, cfg.Database.URL, log)
			if err != nil {
				return err
			}
			defer st.Close()
			if err := store.CheckMigrated(ctx, st.Pool()); err != nil {
				return err
			}
			envs := map[string]bool{}
			for name, e := range cfg.Environments {
				envs[name] = e.Protected
			}
			if err := st.SyncCatalog(ctx, cfg.ServiceNames(), envs); err != nil {
				return err
			}

			m := metrics.New()
			m.RegisterQueueDepth(st.QueueDepth, log)
			srv := &http.Server{
				Addr:              cfg.Server.Listen,
				Handler:           api.New(cfg, st, auth.New(ctx, cfg.Auth), m, log).Handler(),
				ReadHeaderTimeout: 10 * time.Second,
				ReadTimeout:       30 * time.Second,
				WriteTimeout:      60 * time.Second,
				IdleTimeout:       2 * time.Minute,
			}
			return serveHTTP(ctx, srv, cfg.Server.ShutdownTimeout, log)
		},
	}
	configFlag(cmd, &cfgPath)
	return cmd
}

func newWorkerCmd() *cobra.Command {
	var cfgPath, id string
	cmd := &cobra.Command{
		Use:   "worker",
		Short: "Run the deployment worker",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if id == "" {
				id = worker.DefaultID()
			}
			log := newLogger(cmd.ErrOrStderr()).With("component", "worker")
			cfg, err := config.Load(cfgPath)
			if err != nil {
				return err
			}
			ctx, stop := signalContext(cmd.Context())
			defer stop()

			st, err := connect(ctx, cfg.Database.URL, log)
			if err != nil {
				return err
			}
			defer st.Close()
			if err := store.CheckMigrated(ctx, st.Pool()); err != nil {
				return err
			}
			targets, err := target.Build(cfg.Targets)
			if err != nil {
				return err
			}
			m := metrics.New()
			w := worker.New(id, cfg, st, targets, gate.New(cfg.Prometheus.URL, cfg.Prometheus.Timeout), m, log)

			mux := http.NewServeMux()
			mux.Handle("GET /metrics", m.Handler())
			mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
			mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
				rctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				if err := st.Ping(rctx); err != nil {
					http.Error(w, "database unavailable", http.StatusServiceUnavailable)
					return
				}
				_, _ = w.Write([]byte("ready\n"))
			})
			srv := &http.Server{Addr: cfg.Worker.MetricsListen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}

			// The metrics endpoint outlives the worker loop so the final
			// state of a draining worker can still be scraped.
			httpCtx, stopHTTP := context.WithCancel(context.WithoutCancel(ctx))
			httpErr := make(chan error, 1)
			go func() { httpErr <- serveHTTP(httpCtx, srv, 5*time.Second, log) }()

			runErr := w.Run(ctx)
			stopHTTP()
			return errors.Join(runErr, <-httpErr)
		},
	}
	configFlag(cmd, &cfgPath)
	cmd.Flags().StringVar(&id, "id", os.Getenv("SHIPYARD_WORKER_ID"), "worker ID used for leases (default hostname-pid; env SHIPYARD_WORKER_ID)")
	return cmd
}

func newMigrateCmd() *cobra.Command {
	var cfgPath string
	cmd := &cobra.Command{
		Use:   "migrate",
		Short: "Apply database migrations (uses SHIPYARD_DATABASE_URL, or database.url from --config)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			log := newLogger(cmd.ErrOrStderr()).With("component", "migrate")
			url := os.Getenv("SHIPYARD_DATABASE_URL")
			if url == "" {
				cfg, err := config.Load(cfgPath)
				if err != nil {
					return err
				}
				url = cfg.Database.URL
			}
			ctx, stop := signalContext(cmd.Context())
			defer stop()
			st, err := connect(ctx, url, log)
			if err != nil {
				return err
			}
			defer st.Close()
			applied, err := store.Migrate(ctx, st.Pool(), log)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "migrations applied: %d\n", len(applied))
			return nil
		},
	}
	configFlag(cmd, &cfgPath)
	return cmd
}

func newHashTokenCmd() *cobra.Command {
	var generate bool
	cmd := &cobra.Command{
		Use:   "hash-token [token]",
		Short: "Print the SHA-256 of an API token for auth.tokens[].sha256 (reads stdin without argument)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			out := cmd.OutOrStdout()
			var token string
			switch {
			case generate:
				t, err := randomToken()
				if err != nil {
					return err
				}
				token = t
				fmt.Fprintf(out, "token: %s\nsha256: ", token)
			case len(args) == 1:
				token = args[0]
			default:
				var line string
				if _, err := fmt.Fscanln(cmd.InOrStdin(), &line); err != nil {
					return fmt.Errorf("read token from stdin: %w", err)
				}
				token = line
			}
			if token == "" {
				return errors.New("empty token")
			}
			fmt.Fprintln(out, auth.HashToken(token))
			return nil
		},
	}
	cmd.Flags().BoolVar(&generate, "generate", false, "generate a random token and print it with its hash")
	return cmd
}
