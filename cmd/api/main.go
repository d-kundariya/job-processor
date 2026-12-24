// Command api is the producer/operator HTTP service.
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

	"github.com/d-kundariya/job-processor/internal/api"
	"github.com/d-kundariya/job-processor/internal/config"
	"github.com/d-kundariya/job-processor/internal/metrics"
	"github.com/d-kundariya/job-processor/internal/platform"
	"github.com/d-kundariya/job-processor/internal/queue"
	"github.com/d-kundariya/job-processor/internal/store"
)

func main() {
	cfg := config.LoadCommon()
	log := platform.Logger(cfg.LogLevel, "api")
	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = ":8080"
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rdb, err := platform.Redis(ctx, cfg, log)
	if err != nil {
		log.Error("startup failed", "err", err)
		os.Exit(1)
	}
	defer rdb.Close()

	broker, err := queue.NewRedisBroker(ctx, rdb, cfg.KeyPrefix, cfg.Group)
	if err != nil {
		log.Error("broker init failed", "err", err)
		os.Exit(1)
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := metrics.New(reg)
	go m.PollQueueDepth(ctx, broker, 5*time.Second, log)

	srv := api.NewServer(broker,
		store.NewRedisStatus(rdb, cfg.KeyPrefix, 7*24*time.Hour),
		store.NewRedisLedger(rdb, cfg.KeyPrefix),
		m, reg, log)

	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		log.Info("api listening", "addr", addr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	log.Info("api stopped")
}
