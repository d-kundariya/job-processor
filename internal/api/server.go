// Package api exposes the HTTP interface for producers and operators.
package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/d-kundariya/job-processor/internal/job"
	"github.com/d-kundariya/job-processor/internal/metrics"
	"github.com/d-kundariya/job-processor/internal/queue"
	"github.com/d-kundariya/job-processor/internal/store"
)

const maxBodyBytes = 1 << 20 // 1 MiB

// Server wires HTTP routes to the broker and stores.
type Server struct {
	broker queue.Broker
	status store.Status
	ledger store.Ledger
	m      *metrics.Metrics
	gather prometheus.Gatherer
	log    *slog.Logger
}

func NewServer(b queue.Broker, st store.Status, l store.Ledger, m *metrics.Metrics, g prometheus.Gatherer, log *slog.Logger) *Server {
	return &Server{broker: b, status: st, ledger: l, m: m, gather: g, log: log}
}

// Routes returns the HTTP handler (Go 1.22+ method-aware routing).
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", s.enqueue)
	mux.HandleFunc("GET /v1/jobs/{id}", s.getJob)
	mux.HandleFunc("GET /v1/dlq", s.listDead)
	mux.HandleFunc("POST /v1/dlq/{id}/replay", s.replay)
	mux.HandleFunc("GET /v1/stats", s.stats)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.gather, promhttp.HandlerOpts{}))
	return s.logRequests(mux)
}

type enqueueRequest struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
	MaxAttempts    int             `json:"max_attempts"`
}

func (s *Server) enqueue(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req enqueueRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	// The Idempotency-Key header wins over the body field (common API convention).
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		key = req.IdempotencyKey
	}
	j := job.New(req.Type, req.Payload, key)
	j.MaxAttempts = req.MaxAttempts
	if err := j.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.broker.Enqueue(r.Context(), j); err != nil {
		s.log.Error("enqueue failed", "err", err)
		writeError(w, http.StatusServiceUnavailable, "queue unavailable")
		return
	}
	_ = s.status.Set(r.Context(), job.Record{ID: j.ID, Type: j.Type, Status: job.StatusQueued, UpdatedAt: time.Now().UTC()})
	s.m.Enqueued.WithLabelValues(j.Type).Inc()
	writeJSON(w, http.StatusAccepted, map[string]string{"id": j.ID, "idempotency_key": j.IdempotencyKey, "status": string(job.StatusQueued)})
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	rec, err := s.status.Get(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) listDead(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	items, err := s.broker.ListDead(r.Context(), limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if items == nil {
		items = []queue.DeadLetter{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

func (s *Server) replay(w http.ResponseWriter, r *http.Request) {
	j, err := s.broker.Replay(r.Context(), r.PathValue("id"))
	if errors.Is(err, queue.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not in DLQ")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	_ = s.status.Set(r.Context(), job.Record{ID: j.ID, Type: j.Type, Status: job.StatusQueued, UpdatedAt: time.Now().UTC()})
	s.m.Replayed.Inc()
	writeJSON(w, http.StatusAccepted, map[string]string{"id": j.ID, "status": string(job.StatusQueued)})
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	st, err := s.broker.Stats(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := map[string]any{"queue": st}
	if s.ledger != nil {
		if count, sum, err := s.ledger.Totals(r.Context()); err == nil {
			out["ledger"] = map[string]int64{"count": count, "sum": sum}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) { r.code = code; r.ResponseWriter.WriteHeader(code) }

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)
		if r.URL.Path == "/metrics" || r.URL.Path == "/healthz" {
			return
		}
		s.log.Info("http", "method", r.Method, "path", r.URL.Path, "status", rec.code, "dur_ms", time.Since(start).Milliseconds())
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
