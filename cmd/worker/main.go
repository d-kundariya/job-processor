// Command worker consumes jobs from Redis Streams.
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/d-kundariya/job-processor/internal/config"
	"github.com/d-kundariya/job-processor/internal/metrics"
	"github.com/d-kundariya/job-processor/internal/platform"
	"github.com/d-kundariya/job-processor/internal/queue"
	"github.com/d-kundariya/job-processor/internal/store"
	"github.com/d-kundariya/job-processor/internal/worker"
)

func main() {
	common := config.LoadCommon()
	log := platform.Logger(common.LogLevel, "worker")

	wcfg, metricsAddr, err := config.LoadWorker()
	if err != nil {
		log.Error("invalid worker config", "err", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rdb, err := platform.Redis(ctx, common, log)
	if err != nil {
		log.Error("startup failed", "err", err)
		os.Exit(1)
	}
	defer rdb.Close()

	broker, err := queue.NewRedisBroker(ctx, rdb, common.KeyPrefix, common.Group)
	if err != nil {
		log.Error("broker init failed", "err", err)
		os.Exit(1)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := metrics.New(reg)

	ledger := store.NewRedisLedger(rdb, common.KeyPrefix)
	pool, err := worker.New(wcfg, broker,
		store.NewRedisIdempotency(rdb, common.KeyPrefix, 7*24*time.Hour),
		store.NewRedisStatus(rdb, common.KeyPrefix, 7*24*time.Hour),
		worker.DefaultRegistry(ledger), m, log)
	if err != nil {
		log.Error("worker init failed", "err", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	msrv := &http.Server{Addr: metricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := msrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server failed", "err", err)
		}
	}()

	log.Info("worker started", "concurrency", wcfg.Concurrency, "metrics", metricsAddr,
		"job_timeout", wcfg.JobTimeout, "visibility_timeout", wcfg.VisibilityTimeout)
	_ = pool.Run(ctx)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = msrv.Shutdown(shutdownCtx)
}
