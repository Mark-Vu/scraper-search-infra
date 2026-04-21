package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/proxtest/prox/internal/cache"
	"github.com/proxtest/prox/internal/config"
	"github.com/proxtest/prox/internal/observability"
	"github.com/proxtest/prox/internal/queue"
)

// Server is a stdlib net/http API: search read path, scrape trigger,
// metrics, and health.
type Server struct {
	cfg      config.Config
	cache    *cache.Cache
	queue    *queue.Queue
	breakers *observability.Registry
	metrics  *observability.Metrics
	log      *slog.Logger
}

func NewServer(cfg config.Config, c *cache.Cache, q *queue.Queue, br *observability.Registry, m *observability.Metrics, log *slog.Logger) *Server {
	return &Server{cfg: cfg, cache: c, queue: q, breakers: br, metrics: m, log: log}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/readyz", s.handleHealth)
	mux.Handle("/metrics", s.metrics.Handler())
	mux.HandleFunc("/search", s.handleSearch)
	mux.HandleFunc("/scrape", s.handleScrape)
	mux.HandleFunc("/breakers", s.handleBreakers)
	return s.withMiddleware(mux)
}

func (s *Server) withMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rid := requestID()
		ctx := r.Context()
		rw := &statusWriter{ResponseWriter: w, status: 200}
		next.ServeHTTP(rw, r.WithContext(ctx))
		s.metrics.ObserveSince("prox_http_request_duration_seconds",
			map[string]string{"path": r.URL.Path, "method": r.Method}, start)
		s.metrics.Inc("prox_http_requests_total",
			map[string]string{"path": r.URL.Path, "method": r.Method, "status": http.StatusText(rw.status)})
		s.log.Info("http",
			"req_id", rid,
			"path", r.URL.Path,
			"method", r.Method,
			"status", rw.status,
			"dur_ms", time.Since(start).Milliseconds(),
		)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) { w.status = code; w.ResponseWriter.WriteHeader(code) }

type searchResponse struct {
	Query    string                  `json:"query"`
	Results  map[string]*cache.Entry `json:"results"`
	Refreshing []string              `json:"refreshing,omitempty"`
	Degraded []string                `json:"degraded,omitempty"`
	TookMs   int64                   `json:"took_ms"`
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		http.Error(w, `{"error":"missing q"}`, http.StatusBadRequest)
		return
	}
	q = cache.NormalizeQuery(q)

	retailers := s.selectedRetailers(r)
	resp := searchResponse{Query: q, Results: map[string]*cache.Entry{}}

	for _, retailer := range retailers {
		entry, status, err := s.cache.Get(r.Context(), retailer, q)
		if err != nil {
			s.log.Error("cache get failed", "retailer", retailer, "err", err)
			continue
		}
		switch status {
		case cache.Fresh:
			resp.Results[retailer] = entry
			s.metrics.Inc("prox_search_cache_hits_total", map[string]string{"retailer": retailer, "kind": "fresh"})
		case cache.Stale:
			resp.Results[retailer] = entry
			resp.Degraded = append(resp.Degraded, retailer)
			s.metrics.Inc("prox_search_cache_hits_total", map[string]string{"retailer": retailer, "kind": "stale"})
			s.enqueueRefresh(r.Context(), retailer, q)
			resp.Refreshing = append(resp.Refreshing, retailer)
		case cache.Missing:
			s.metrics.Inc("prox_search_cache_misses_total", map[string]string{"retailer": retailer})
			s.enqueueRefresh(r.Context(), retailer, q)
			resp.Refreshing = append(resp.Refreshing, retailer)
		}
	}

	// If we have nothing at all yet, briefly wait for any worker to land
	// fresh data before responding (degraded UX > pure miss).
	if len(resp.Results) == 0 && len(resp.Refreshing) > 0 {
		s.waitForAny(r.Context(), q, resp.Refreshing, &resp)
	}

	resp.TookMs = time.Since(start).Milliseconds()
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) selectedRetailers(r *http.Request) []string {
	param := r.URL.Query().Get("retailers")
	if param == "" {
		return config.Retailers(s.cfg)
	}
	parts := strings.Split(param, ",")
	out := make([]string, 0, len(parts))
	allowed := map[string]struct{}{}
	for _, n := range config.Retailers(s.cfg) {
		allowed[n] = struct{}{}
	}
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if _, ok := allowed[p]; ok {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return config.Retailers(s.cfg)
	}
	return out
}

func (s *Server) enqueueRefresh(ctx context.Context, retailer, query string) {
	if !s.breakers.Get(retailer).Allow() {
		s.metrics.Inc("prox_refresh_short_circuited_total", map[string]string{"retailer": retailer})
		return
	}
	job := &queue.Job{
		ID:         requestID(),
		Retailer:   retailer,
		Query:      query,
		MaxRetries: s.cfg.MaxRetries,
	}
	err := s.queue.Enqueue(ctx, job)
	switch {
	case err == nil:
		s.metrics.Inc("prox_refresh_enqueued_total", map[string]string{"retailer": retailer})
	case errors.Is(err, queue.ErrDuplicate):
		s.metrics.Inc("prox_refresh_deduped_total", map[string]string{"retailer": retailer})
	default:
		s.log.Error("enqueue failed", "retailer", retailer, "err", err)
	}
}

func (s *Server) waitForAny(ctx context.Context, query string, retailers []string, resp *searchResponse) {
	waitCtx, cancel := context.WithTimeout(ctx, s.cfg.APIWaitForFresh)
	defer cancel()
	type hit struct {
		retailer string
		entry    *cache.Entry
	}
	ch := make(chan hit, len(retailers))
	for _, retailer := range retailers {
		go func(r string) {
			sub := s.cache.Subscribe(waitCtx, r, query)
			defer sub.Close()
			msgs := sub.Channel()
			select {
			case <-waitCtx.Done():
				return
			case <-msgs:
				e, status, err := s.cache.Get(waitCtx, r, query)
				if err == nil && status != cache.Missing {
					ch <- hit{retailer: r, entry: e}
				}
			}
		}(retailer)
	}
	select {
	case h := <-ch:
		resp.Results[h.retailer] = h.entry
	case <-waitCtx.Done():
	}
}

type scrapeRequest struct {
	Retailer string `json:"retailer"`
	Query    string `json:"query"`
}

func (s *Server) handleScrape(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"POST only"}`, http.StatusMethodNotAllowed)
		return
	}
	var body scrapeRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, `{"error":"bad body"}`, http.StatusBadRequest)
		return
	}
	body.Query = cache.NormalizeQuery(body.Query)
	if body.Retailer == "" || body.Query == "" {
		http.Error(w, `{"error":"retailer and query required"}`, http.StatusBadRequest)
		return
	}
	job := &queue.Job{
		ID:         requestID(),
		Retailer:   body.Retailer,
		Query:      body.Query,
		MaxRetries: s.cfg.MaxRetries,
	}
	err := s.queue.Enqueue(r.Context(), job)
	switch {
	case err == nil:
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "enqueued", "job_id": job.ID})
	case errors.Is(err, queue.ErrDuplicate):
		writeJSON(w, http.StatusOK, map[string]any{"status": "deduplicated"})
	default:
		s.log.Error("scrape enqueue failed", "err", err)
		http.Error(w, `{"error":"enqueue failed"}`, http.StatusInternalServerError)
	}
}

func (s *Server) handleBreakers(w http.ResponseWriter, _ *http.Request) {
	snap := s.breakers.Snapshot()
	out := make(map[string]string, len(snap))
	for k, v := range snap {
		out[k] = v.String()
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func requestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
