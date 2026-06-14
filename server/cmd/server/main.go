// Command server runs one collaboration server instance.
//
// Configuration is environment-based (12-factor):
//
//	ADDR             listen address               (default ":8080")
//	DATABASE_URL     Postgres DSN; empty selects the in-memory store
//	                 (volatile — development only, loudly logged)
//	REDIS_ADDR       Redis host:port for cross-instance fan-out; empty
//	                 selects the in-process bus (single instance only)
//	STATIC_DIR       built frontend to serve at / (optional)
//	ALLOWED_ORIGINS  comma-separated Origin allowlist for WebSocket
//	                 upgrades, or "*" (default "*" for local development)
//	SNAPSHOT_EVERY   ops between snapshots (default 200)
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/yajatmishra/crdt-collab/server/internal/hub"
	"github.com/yajatmishra/crdt-collab/server/internal/pubsub"
	"github.com/yajatmishra/crdt-collab/server/internal/server"
	"github.com/yajatmishra/crdt-collab/server/internal/store"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx := context.Background()

	addr := envOr("ADDR", ":8080")

	var st store.Store
	if dsn := os.Getenv("DATABASE_URL"); dsn != "" {
		pg, err := store.NewPostgres(ctx, dsn)
		if err != nil {
			log.Error("postgres init failed", "err", err)
			os.Exit(1)
		}
		st = pg
		log.Info("store: postgres")
	} else {
		st = store.NewMemory()
		log.Warn("store: in-memory (volatile, development only — set DATABASE_URL for persistence)")
	}

	var bus pubsub.PubSub
	if raddr := os.Getenv("REDIS_ADDR"); raddr != "" {
		r, err := pubsub.NewRedis(ctx, raddr)
		if err != nil {
			log.Error("redis init failed", "err", err)
			os.Exit(1)
		}
		bus = r
		log.Info("bus: redis", "addr", raddr)
	} else {
		bus = pubsub.NewMemory()
		log.Info("bus: in-process (single instance)")
	}

	snapshotEvery := 200
	if v := os.Getenv("SNAPSHOT_EVERY"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			log.Error("invalid SNAPSHOT_EVERY", "value", v)
			os.Exit(1)
		}
		snapshotEvery = n
	}

	h := hub.New(st, bus, hub.Config{SnapshotEvery: snapshotEvery, Logger: log})

	origins := strings.Split(envOr("ALLOWED_ORIGINS", "*"), ",")
	handler := server.Handler(h, os.Getenv("STATIC_DIR"), origins, log)

	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() { errCh <- httpSrv.ListenAndServe() }()
	log.Info("listening", "addr", addr)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-sigCh:
		log.Info("shutting down", "signal", sig.String())
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Error("listen failed", "err", err)
			os.Exit(1)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx) // stop accepting, close idle conns
	h.Close()                         // retire actors, flush final snapshots
	st.Close()
	log.Info("bye")
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
