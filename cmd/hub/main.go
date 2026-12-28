package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"distributed-event-hub/internal/cache"
	"distributed-event-hub/internal/limiter"
	"distributed-event-hub/internal/relay"
	"distributed-event-hub/internal/socket"
	"distributed-event-hub/internal/storage"
	"distributed-event-hub/internal/streaming"
	"distributed-event-hub/internal/telemetry"

	"github.com/google/uuid"
	// promhttp is the HTTP handler that translates Prometheus metrics into HTTP-readable scrape text.
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

var (
	port        string = os.Getenv("PORT")
	redisAddr   string = os.Getenv("REDIS_ADDR")
	databaseURL string = os.Getenv("DATABASE_URL")
	instanceID  string = os.Getenv("INSTANCE_ID")
)

// Muah: HealthResponse is returned by GET /healthz for frontend and orchestration probes.
type HealthResponse struct {
	Status    string `json:"status"`
	Service   string `json:"service"`
	Timestamp string `json:"timestamp"`
}

// Muah: APIErrorResponse defines a structured error envelope for API responses.
type APIErrorResponse struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	RetryAfter int    `json:"retry_after,omitempty"`
}

// Muah: writeAPIError encodes a consistent APIErrorResponse JSON body with the given HTTP status.
func writeAPIError(w http.ResponseWriter, status int, code, message string, retryAfter int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(APIErrorResponse{
		Code:       code,
		Message:    message,
		RetryAfter: retryAfter,
	})
}

func main() {
	if port == "" {
		port = "8080"
	}
	if redisAddr == "" {
		redisAddr = "redis:6379"
	}
	if databaseURL == "" {
		databaseURL = "postgres://postgres:password@localhost:5432/event_hub?sslmode=disable"
	}
	if instanceID == "" {
		instanceID = "hub-node-default"
	}

	// 1. Root Context and Signal-Based Graceful Shutdown
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 2. Initialize Redis Client
	rdb := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		Password: "",
		DB:       0,
	})

	pong, err := rdb.Ping(ctx).Result()
	if err != nil {
		slog.Error("Failed to connect to Redis", "error", err)
	} else {
		slog.Info("Connected to Redis successfully", "response", pong)
	}

	// 3. Initialize PostgreSQL Connection Pool (pgxpool)
	pool, err := storage.NewPool(ctx, databaseURL)
	if err != nil {
		slog.Error("Fatal: failed to initialize PostgreSQL connection pool", "error", err)
		os.Exit(1)
	}
	slog.Info("Connected to PostgreSQL connection pool successfully")

	// 4. Initialize Storage Repository
	repo := storage.NewRepository(pool)

	// 5. Initialize In-Memory WebSocket Hub
	hub := socket.NewHub()
	go hub.Run()

	// 6. Initializes the producer that batches streaming events dynamically based on load.
	// Connects the outbox relay directly to the partitioned stream producer.
	streamPublisher := streaming.NewAdaptiveBatchProducer(
		rdb,
		4,                  // 4 parallel partition streams
		500,                // 500-item micro-batch threshold
		5*time.Millisecond, // 5ms elapsed window
		100000,             // MAXLEN ~ 100000 approximate capping
	)

	// 7. Initialize and start OutboxPoller (Relay Worker) as background goroutine
	outboxPoller := relay.NewOutboxPoller(
		pool,
		streamPublisher,     // <--- We inject AdaptiveBatchProducer!
		100,                 // batch size
		50*time.Millisecond, // polling interval
		"events:transfers",  // Base Redis stream key
	)
	go func() {
		if err := outboxPoller.Start(ctx); err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("Outbox poller terminated with error", "error", err)
		}
	}()

	// 8. Initialize Dual-Loop Consumer Group Engine
	// Consumes events from Redis Streams and forwards them to hub.Broadcast for live WebSocket emission
	consumerGroup := streaming.NewStreamConsumerGroup(
		rdb,
		hub,
		"events:transfers",   // Base stream
		"hub-consumer-group", // Consumer group name
		instanceID,           // Unique consumer name (e.g., app-1 or app-2)
		4,                    // 4 partitions
	)
	go func() {
		if err := consumerGroup.Start(ctx); err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("Stream consumer group terminated with error", "error", err)
		}
	}()

	// 8b. Initialize Prometheus Lag Exporter (monitors consumer lag per stream partition)
	lagExporter := telemetry.NewLagExporter(
		rdb,
		"events:transfers",
		"hub-consumer-group",
		4,
		2*time.Second,
	)
	lagExporter.Start(ctx)

	// 9. Rate limiter middleware (10 requests/sec per IP)
	ratelimiter := limiter.NewLimiter(rdb, 10, time.Second)

	// Muah: Initialize lightweight JWT + bcrypt auth configuration (Milestone 6).
	auth := loadAuthConfig()

	// 10. HTTP Routing
	metricsHandler := cache.NewMetricsHandler(rdb)
	mux := http.NewServeMux()

	// Muah: Auth endpoints (Milestone 6)
	mux.HandleFunc("POST /api/v1/auth/login", auth.handleLogin)
	mux.HandleFunc("POST /api/v1/auth/logout", auth.handleLogout)

	// WebSocket Upgrade endpoint (protected by requireAuth)
	mux.Handle("GET /ws", auth.requireAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		socket.ServeWs(hub, w, r)
	})))

	// POST /api/v1/transfers (protected by requireAuth):
	mux.Handle("POST /api/v1/transfers", auth.requireAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var params storage.TransferParams
		if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
			// Muah: Use structured APIErrorResponse envelope.
			writeAPIError(w, http.StatusBadRequest, "INVALID_PAYLOAD", "Invalid request payload", 0)
			return
		}
		defer r.Body.Close()

		result, err := repo.Transfer(r.Context(), params)
		if err != nil {
			// Muah: Use structured APIErrorResponse envelope for transfer errors.
			switch {
			case errors.Is(err, storage.ErrInsufficientBalance):
				writeAPIError(w, http.StatusUnprocessableEntity, "INSUFFICIENT_BALANCE", "Insufficient balance", 0)
			case errors.Is(err, storage.ErrAccountNotFound):
				writeAPIError(w, http.StatusNotFound, "ACCOUNT_NOT_FOUND", "One or more accounts not found", 0)
			case errors.Is(err, storage.ErrCurrencyMismatch):
				writeAPIError(w, http.StatusBadRequest, "CURRENCY_MISMATCH", "Currency mismatch between accounts", 0)
			case errors.Is(err, storage.ErrSelfTransfer):
				writeAPIError(w, http.StatusBadRequest, "SELF_TRANSFER", "Cannot transfer to the same account", 0)
			case errors.Is(err, storage.ErrInvalidAmount):
				writeAPIError(w, http.StatusBadRequest, "INVALID_AMOUNT", "Transfer amount must be strictly positive", 0)
			default:
				slog.Error("Unexpected error during transfer execution", "error", err)
				writeAPIError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "Internal transaction failure", 0)
			}
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(result)
	})))

	// Muah: GET /api/v1/accounts returns the list of accounts for the frontend ledger UI (protected by requireAuth).
	mux.Handle("GET /api/v1/accounts", auth.requireAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accounts, err := repo.ListAccounts(r.Context())
		if err != nil {
			slog.Error("Failed to list accounts", "error", err)
			writeAPIError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to load accounts", 0)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(accounts)
	})))

	// Muah: GET /api/v1/accounts/{id}/entries returns newest-first ledger entries for an account (protected by requireAuth).
	mux.Handle("GET /api/v1/accounts/{id}/entries", auth.requireAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accountID, err := uuid.Parse(r.PathValue("id"))
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "INVALID_ACCOUNT_ID", "Invalid account ID format", 0)
			return
		}

		entries, err := repo.ListAccountEntries(r.Context(), accountID)
		if err != nil {
			if errors.Is(err, storage.ErrAccountNotFound) {
				writeAPIError(w, http.StatusNotFound, "ACCOUNT_NOT_FOUND", "Account not found", 0)
				return
			}
			slog.Error("Failed to list account entries", "account_id", accountID, "error", err)
			writeAPIError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to load ledger entries", 0)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(entries)
	})))

	// Cached Metrics endpoint
	mux.Handle("GET /api/v1/metrics/{id}", metricsHandler)

	// Prometheus Metrics Scrape Endpoint
	mux.Handle("GET /metrics", promhttp.Handler())

	// Muah: Read-only DLQ inspection endpoint scanning events:dlq:* streams (Milestone 4).
	type DLQEntry struct {
		Stream string                 `json:"stream"`
		ID     string                 `json:"id"`
		Values map[string]interface{} `json:"values"`
	}
	mux.Handle("GET /api/v1/streams/dlq", auth.requireAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		var cursor uint64
		streams := make([]string, 0)
		for {
			keys, next, err := rdb.Scan(ctx, cursor, "events:dlq:*", 50).Result()
			if err != nil {
				slog.Error("Failed to scan DLQ streams", "error", err)
				writeAPIError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "Failed to scan DLQ streams", 0)
				return
			}
			streams = append(streams, keys...)
			cursor = next
			if cursor == 0 {
				break
			}
		}

		entries := make([]DLQEntry, 0)
		for _, stream := range streams {
			msgs, err := rdb.XRevRangeN(ctx, stream, "+", "-", 20).Result()
			if err != nil {
				slog.Error("Failed to read DLQ stream", "stream", stream, "error", err)
				continue
			}
			for _, m := range msgs {
				entries = append(entries, DLQEntry{
					Stream: stream,
					ID:     m.ID,
					Values: m.Values,
				})
			}
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(entries)
	})))

	// Muah: Health check endpoint verifying PostgreSQL and Redis connectivity.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		serviceName := os.Getenv("INSTANCE_ID")
		if serviceName == "" {
			serviceName = "deh-hub"
		}

		pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		status := "ok"
		httpStatus := http.StatusOK

		if err := pool.Ping(pingCtx); err != nil {
			status = "degraded"
			httpStatus = http.StatusServiceUnavailable
		} else if err := rdb.Ping(pingCtx).Err(); err != nil {
			status = "degraded"
			httpStatus = http.StatusServiceUnavailable
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(httpStatus)
		json.NewEncoder(w).Encode(HealthResponse{
			Status:    status,
			Service:   serviceName,
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	})

	serverAddr := ":" + port
	server := &http.Server{
		Addr: serverAddr,
		// Muah: Wrap rate limiter and mux with CORS middleware.
		Handler: corsMiddleware(ratelimiter.Middleware(mux)),
	}

	// 11. Start HTTP Server in a separate goroutine so main can wait for OS signals
	go func() {
		slog.Info(fmt.Sprintf("HTTP Server listening on %s", serverAddr))
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP server failed", "error", err)
		}
	}()

	// =========================================================================
	// 12. COORDINATED GRACEFUL TEARDOWN
	// =========================================================================
	<-ctx.Done() // Block until SIGINT or SIGTERM arrives
	slog.Info("Shutdown signal received: initiating coordinated graceful teardown...")

	// Create a hard 10-second timeout for the graceful shutdown phase
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	// Step A: Stop accepting new HTTP requests and finish in-flight requests
	slog.Info("Teardown Step A: Shutting down HTTP server...")
	if err := server.Shutdown(shutdownCtx); err != nil {
		slog.Error("Error during HTTP server shutdown", "error", err)
	}

	// Step B: Send all pending micro-batches from active producers to Redis.
	slog.Info("Teardown Step B: Flushing active stream producer pipelines...")
	streamPublisher.Close()
	lagExporter.Stop()

	// Step C: Allow background outbox poller and consumer groups to exit (triggered by ctx cancellation)
	slog.Info("Teardown Step C: Draining consumer group worker pools and outbox poller...")
	// Allow active in-flight worker tasks to drain and send XACK
	time.Sleep(500 * time.Millisecond) 

	// Step D: Close Redis and PostgreSQL connection pools
	slog.Info("Teardown Step D: Closing database and Redis connection pools...")
	pool.Close()
	if err := rdb.Close(); err != nil {
		slog.Error("Error closing Redis client", "error", err)
	}

	slog.Info("Graceful teardown completed successfully. Goodbye!")
}
