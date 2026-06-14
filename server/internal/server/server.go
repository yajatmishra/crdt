// Package server wires the hub into HTTP: WebSocket upgrades, a small debug
// read API, health checks, and (optionally) the built frontend.
package server

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"

	"github.com/gorilla/websocket"

	"github.com/yajatmishra/crdt-collab/server/internal/hub"
)

var docIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Handler builds the HTTP routing for one hub.
//
// allowedOrigins guards the WebSocket upgrade against cross-site hijacking
// ("*" disables the check — acceptable for local demos, not for a deployment
// with authentication; see docs/ARCHITECTURE.md §security).
func Handler(h *hub.Hub, staticDir string, allowedOrigins []string, log *slog.Logger) http.Handler {
	originOK := func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" {
			return true // non-browser client (tests, CLI tools)
		}
		u, err := url.Parse(origin)
		if err != nil {
			return false
		}
		for _, allowed := range allowedOrigins {
			if allowed == "*" || u.Host == allowed {
				return true
			}
		}
		return u.Host == r.Host // same-origin always allowed
	}

	upgrader := websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		CheckOrigin:     originOK,
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Warn("upgrade failed", "err", err)
			return
		}
		hub.Serve(h, conn) // blocks for the life of the connection
	})

	// Debug/read API: the materialized document. Also what the integration
	// tests and `curl` demos use to observe convergence from the outside.
	mux.HandleFunc("GET /api/docs/{doc}/text", func(w http.ResponseWriter, r *http.Request) {
		doc := r.PathValue("doc")
		if !docIDRe.MatchString(doc) {
			http.Error(w, "invalid doc id", http.StatusBadRequest)
			return
		}
		text, seq, err := h.Text(doc)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"doc": doc, "seq": seq, "text": text})
	})

	if staticDir != "" {
		mux.Handle("GET /", spaHandler(staticDir))
	}
	return mux
}

// spaHandler serves the built frontend, falling back to index.html for
// client-side routes.
func spaHandler(dir string) http.Handler {
	fs := http.FileServer(http.Dir(dir))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			if f, err := http.Dir(dir).Open(r.URL.Path); err == nil {
				_ = f.Close()
				fs.ServeHTTP(w, r)
				return
			}
		}
		http.ServeFile(w, r, dir+"/index.html")
	})
}
