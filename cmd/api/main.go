package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"time"
	"github.com/thomasjames433/mini-stripe/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

)

func main(){
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := config.Load()
	// Create a context with a 5-second timeout for startup connections.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Connect to PostgreSQL
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("failed to create postgres pool", "error", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		logger.Error("failed to ping postgres", "error", err)
		os.Exit(1)
	}
	logger.Info("connected to postgres")
	// 2. Connect to Redis
	rdb := redis.NewClient(&redis.Options{
		Addr: cfg.RedisAddr,
	})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Error("failed to ping redis", "error", err)
		os.Exit(1)
	}
	logger.Info("connected to redis")

	// 3. Register HTTP routes (Go 1.22+ supports "METHOD /path")

	mux:= http.NewServeMux()

	mux.HandleFunc("GET /healthz",healthHandler)

	addr := ":" + cfg.Port
	logger.Info("starting api server", "addr", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		logger.Error("server exited with error", "error", err)
		os.Exit(1)
	}


}


func healthHandler(w http.ResponseWriter, r *http.Request) {
	// Tell the client we are sending JSON
	w.Header().Set("Content-Type", "application/json")
	// Turn {"status": "ok"} into JSON and write it into the response
	response := map[string]string{"status": "ok"}
	json.NewEncoder(w).Encode(response)
}
