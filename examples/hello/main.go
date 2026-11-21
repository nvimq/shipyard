// Command hello is the sample service used by the shipyard demo and e2e test.
//
// It serves "hello from <version>" and exports hello_http_requests_total
// {code, version}. To make health gates demonstrable without a load
// generator it sends itself SELF_TRAFFIC_RPS requests per second.
//
// Versions ending in "-faulty" simulate a bad release: the pods are Ready
// (readiness probes pass), but half of the requests fail with HTTP 500.
// That is exactly the failure a Prometheus health gate catches and a
// readiness probe does not.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	version := envOr("APP_VERSION", "dev")
	addr := envOr("LISTEN", ":8080")
	rps, _ := strconv.Atoi(envOr("SELF_TRAFFIC_RPS", "5"))
	faulty := strings.HasSuffix(version, "-faulty")
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("version", version)

	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name:        "hello_http_requests_total",
		Help:        "HTTP requests served.",
		ConstLabels: prometheus.Labels{"version": version},
	}, []string{"code"})
	reg := prometheus.NewRegistry()
	reg.MustRegister(requests)
	// Pre-create series so ratios are 0, not "no data", before the first error.
	requests.WithLabelValues("200")
	requests.WithLabelValues("500")

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		if faulty && rand.IntN(2) == 0 { //nolint:gosec // simulated failures need no crypto randomness
			requests.WithLabelValues("500").Inc()
			http.Error(w, "simulated failure", http.StatusInternalServerError)
			return
		}
		requests.WithLabelValues("200").Inc()
		fmt.Fprintf(w, "hello from %s\n", version)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go selfTraffic(ctx, addr, rps)
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("listening", "addr", addr, "faulty", faulty)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Error("server failed", "error", err)
		os.Exit(1)
	}
}

func selfTraffic(ctx context.Context, addr string, rps int) {
	if rps <= 0 {
		return
	}
	url := "http://localhost" + addr[strings.LastIndex(addr, ":"):] + "/"
	client := &http.Client{Timeout: time.Second}
	t := time.NewTicker(time.Second / time.Duration(rps))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			continue
		}
		if resp, err := client.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
