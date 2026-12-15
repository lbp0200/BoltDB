package metrics

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
)

// PprofConfig controls the pprof endpoints mounted on the metrics server.
// pprof leaks runtime internals and can be abused for DoS, so it is disabled
// by default and MUST be protected by basic auth when enabled.
type PprofConfig struct {
	Enabled  bool
	User     string
	Password string
}

// AttachPprof registers the standard pprof handlers behind HTTP basic auth.
// Named profiles (heap, goroutine, allocs, block, mutex, goroutineleak, ...)
// are served by pprof.Index through the /debug/pprof/ subtree.
func AttachPprof(mux *http.ServeMux, user, password string) {
	auth := func(h http.Handler) http.Handler {
		return basicAuth(user, password, h)
	}
	mux.Handle("/debug/pprof/", auth(http.HandlerFunc(pprof.Index)))
	mux.Handle("/debug/pprof/cmdline", auth(http.HandlerFunc(pprof.Cmdline)))
	mux.Handle("/debug/pprof/profile", auth(http.HandlerFunc(pprof.Profile)))
	mux.Handle("/debug/pprof/symbol", auth(http.HandlerFunc(pprof.Symbol)))
	mux.Handle("/debug/pprof/trace", auth(http.HandlerFunc(pprof.Trace)))
}

func basicAuth(user, password string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok ||
			subtle.ConstantTimeCompare([]byte(u), []byte(user)) != 1 ||
			subtle.ConstantTimeCompare([]byte(p), []byte(password)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="pprof"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// AttachHTTP registers debug and Prometheus metric endpoints on the given mux.
func AttachHTTP(mux *http.ServeMux, c *Collector) {
	mux.HandleFunc("/debug/vars", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		s := c.Snapshot()
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		if err := enc.Encode(s); err != nil {
			logger.Logger.Warn().Err(err).Msg("/debug/vars encoding failed")
		}
	})

	mux.HandleFunc("/debug/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		s := c.Snapshot()
		_, _ = w.Write([]byte(s.String()))
	})

	// /metrics — Prometheus exposition format, standard scrape endpoint
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		s := c.Snapshot()
		_, _ = w.Write([]byte(prometheusText(s)))
	})
}

func ServeMetrics(ctx context.Context, addr string, c *Collector, pprofCfg PprofConfig) error {
	mux := http.NewServeMux()
	AttachHTTP(mux, c)
	if pprofCfg.Enabled {
		AttachPprof(mux, pprofCfg.User, pprofCfg.Password)
	}

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	server := &http.Server{
		Addr:        addr,
		Handler:     mux,
		ReadTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Logger.Warn().Err(err).Msg("metrics HTTP server shutdown error")
		}
	}()

	logger.Logger.Info().Str("addr", addr).Msg("metrics HTTP server starting")
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("metrics HTTP server error: %w", err)
	}
	return nil
}
