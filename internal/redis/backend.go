package redis

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/openjobspec/ojs-backend-redis/internal/core"
)

// BackendConfig holds Redis backend configuration.
type BackendConfig struct {
	RedisURL     string
	PoolSize     int // Maximum number of socket connections (default: 50)
	MinIdleConns int // Minimum idle connections to keep warm (default: 5)
}

// RedisBackend implements core.Backend using Redis.
type RedisBackend struct {
	client    *redis.Client
	startTime time.Time
}

// New creates a new RedisBackend.
func New(cfg BackendConfig) (*RedisBackend, error) {
	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return nil, fmt.Errorf("parsing redis URL: %w", err)
	}

	// Explicit pool configuration — library defaults may be insufficient under load
	if opts.PoolSize == 0 {
		opts.PoolSize = 50 // Default: 10 * GOMAXPROCS; explicit for predictable behavior
	}
	if cfg.PoolSize > 0 {
		opts.PoolSize = cfg.PoolSize
	}
	if opts.MinIdleConns == 0 {
		opts.MinIdleConns = 5 // Keep warm connections to avoid cold-start latency
	}
	if cfg.MinIdleConns > 0 {
		opts.MinIdleConns = cfg.MinIdleConns
	}

	client := redis.NewClient(opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("connecting to redis: %w", err)
	}

	// Validate Redis version (OJS requires 7.0+)
	infoResult, err := client.Info(ctx, "server").Result()
	if err == nil {
		if version := parseRedisVersion(infoResult); version != "" {
			major, _, _ := parseVersionParts(version)
			if major < 7 {
				return nil, fmt.Errorf("Redis %s detected; OJS requires Redis 7.0 or later", version)
			}
			slog.Info("Redis version validated", "version", version)
		}
	}

	return &RedisBackend{
		client:    client,
		startTime: time.Now(),
	}, nil
}

// parseRedisVersion extracts the redis_version value from INFO server output.
func parseRedisVersion(info string) string {
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "redis_version:") {
			return strings.TrimPrefix(line, "redis_version:")
		}
	}
	return ""
}

// parseVersionParts splits a "major.minor.patch" version string into its components.
func parseVersionParts(version string) (major, minor, patch int) {
	parts := strings.SplitN(version, ".", 3)
	if len(parts) >= 1 {
		major, _ = strconv.Atoi(parts[0])
	}
	if len(parts) >= 2 {
		minor, _ = strconv.Atoi(parts[1])
	}
	if len(parts) >= 3 {
		patch, _ = strconv.Atoi(parts[2])
	}
	return
}

// Client returns the underlying Redis client for use by auxiliary services
// such as the Pub/Sub broker.
func (b *RedisBackend) Client() *redis.Client {
	return b.client
}

// Close closes the Redis connection.
func (b *RedisBackend) Close() error {
	return b.client.Close()
}

// Health returns the health status.
func (b *RedisBackend) Health(ctx context.Context) (*core.HealthResponse, error) {
	start := time.Now()
	err := b.client.Ping(ctx).Err()
	latency := time.Since(start).Milliseconds()

	resp := &core.HealthResponse{
		Version:       core.OJSVersion,
		UptimeSeconds: int64(time.Since(b.startTime).Seconds()),
	}

	if err != nil {
		resp.Status = "degraded"
		resp.Backend = core.BackendHealth{
			Type:   "redis",
			Status: "disconnected",
			Error:  err.Error(),
		}
		return resp, err
	}

	resp.Status = "ok"
	resp.Backend = core.BackendHealth{
		Type:      "redis",
		Status:    "connected",
		LatencyMs: latency,
	}
	return resp, nil
}
