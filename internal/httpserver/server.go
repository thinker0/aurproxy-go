package httpserver

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"time"

	"github.com/thinker0/aurproxy-go/internal/lifecycle"
	"github.com/thinker0/aurproxy-go/internal/metrics"
)

// Options configures the aurproxy HTTP management handler.
type Options struct {
	EnablePprof       bool
	ShutdownToken     string // Optional Bearer token required for /quitquitquit & /abortabortabort
	OnShutdownTrigger func() // Called asynchronously after /quitquitquit or /abortabortabort to exit cleanly
	ExtraRoutes       []func(mux *http.ServeMux)
	Logger            *slog.Logger
}

// NewHandler builds the aurproxy HTTP management mux matching Python app/module/http.py:
//   - GET  /health           (always HTTP 200 for Aurora UI compatibility)
//   - POST /quitquitquit     (executes shutdown handlers & triggers graceful exit)
//   - POST /abortabortabort  (executes shutdown handlers & triggers graceful exit)
//   - GET  /metrics          (Prometheus 0.0.4 exposition with aurproxy_ prefix)
//   - GET  /metrics.json     (JSON metric snapshot)
//   - /debug/pprof/*         (optional when EnablePprof is true; /cmdline omitted to prevent CLI secret leaks)
func NewHandler(lc *lifecycle.Manager, m *metrics.Metrics, opts Options) http.Handler {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if lc == nil {
		lc = lifecycle.NewManager(logger)
	}
	if m == nil {
		m = metrics.New(false)
	}
	mux := http.NewServeMux()

	handleShutdown := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if opts.ShutdownToken != "" {
			authHeader := r.Header.Get("Authorization")
			token, hasBearer := strings.CutPrefix(authHeader, "Bearer ")
			if !hasBearer || subtle.ConstantTimeCompare([]byte(token), []byte(opts.ShutdownToken)) != 1 {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte("unauthorized"))
				return
			}
		}
		logger.Info("received lifecycle shutdown request", "path", r.URL.Path)
		lc.ExecuteShutdown()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		if opts.OnShutdownTrigger != nil {
			go opts.OnShutdownTrigger()
		}
	}

	mux.HandleFunc("/quitquitquit", handleShutdown)
	mux.HandleFunc("/abortabortabort", handleShutdown)

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ok, msg := lc.CheckHealth(r.Context())
		// Intentionally return HTTP 200 even on failure for Aurora UI parity.
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if !ok {
			_, _ = fmt.Fprintf(w, "Health checks failed: %s", msg)
			return
		}
		_, _ = w.Write([]byte("OK"))
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, err := m.RenderText()
		if err != nil {
			logger.Error("failed to render prometheus metrics", "error", err)
			http.Error(w, "failed to render metrics", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	})

	mux.HandleFunc("/metrics.json", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		snap, err := m.JSONSnapshot()
		if err != nil {
			logger.Error("failed to build metrics.json", "error", err)
			http.Error(w, "failed to build metrics.json", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(snap)
	})

	if opts.EnablePprof {
		// Note: /debug/pprof/cmdline is intentionally NOT exposed to avoid leaking CLI arguments/secrets.
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}

	for _, register := range opts.ExtraRoutes {
		if register != nil {
			register(mux)
		}
	}

	return mux
}

// NewServer creates a hardened *http.Server bound to <bindAddr>:<port>.
// WriteTimeout is intentionally left unset so long-running /quitquitquit (cloud deregister LRO)
// and /debug/pprof/profile requests are not truncated.
func NewServer(bindAddr string, port int, handler http.Handler) *http.Server {
	if bindAddr == "" {
		bindAddr = "0.0.0.0"
	}
	return &http.Server{
		Addr:              net.JoinHostPort(bindAddr, strconv.Itoa(port)),
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}
