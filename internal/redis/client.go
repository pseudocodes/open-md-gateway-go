package redis

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Client wraps the Redis client with additional functionality
type Client struct {
	client *redis.Client
	ctx    context.Context
	logger *zap.Logger
}

// NewClient creates a new Redis client with connection pooling
func NewClient(host string, port int, logger *zap.Logger) (*Client, error) {
	if logger == nil {
		logger = zap.NewNop()
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         fmt.Sprintf("%s:%d", host, port),
		Password:     "", // No password by default
		DB:           0,  // Use default DB
		PoolSize:     100,
		MinIdleConns: 10,
		MaxRetries:   3,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		// 连接失败时的重试策略
		MinRetryBackoff: 8 * time.Millisecond,
		MaxRetryBackoff: 512 * time.Millisecond,
	})

	ctx := context.Background()

	// Test connection with timeout
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := rdb.Ping(pingCtx).Err(); err != nil {
		logger.Error("Failed to connect to Redis",
			zap.String("addr", fmt.Sprintf("%s:%d", host, port)),
			zap.Error(err))
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	logger.Info("Redis client connected",
		zap.String("addr", fmt.Sprintf("%s:%d", host, port)))

	return &Client{
		client: rdb,
		ctx:    ctx,
		logger: logger,
	}, nil
}

// Close closes the Redis connection
func (c *Client) Close() error {
	return c.client.Close()
}

// Ping checks if the Redis connection is alive
func (c *Client) Ping() error {
	ctx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
	defer cancel()

	if err := c.client.Ping(ctx).Err(); err != nil {
		c.logger.Warn("Redis ping failed", zap.Error(err))
		return err
	}
	return nil
}

// Set stores a key-value pair
func (c *Client) Set(key string, value interface{}, expiration time.Duration) error {
	return c.client.Set(c.ctx, key, value, expiration).Err()
}

// Get retrieves a value by key
func (c *Client) Get(key string) (string, error) {
	return c.client.Get(c.ctx, key).Result()
}

// Del deletes one or more keys
func (c *Client) Del(keys ...string) error {
	return c.client.Del(c.ctx, keys...).Err()
}

// Exists checks if a key exists
func (c *Client) Exists(keys ...string) (int64, error) {
	return c.client.Exists(c.ctx, keys...).Result()
}

// HSet sets a field in a hash
func (c *Client) HSet(key string, field string, value interface{}) error {
	return c.client.HSet(c.ctx, key, field, value).Err()
}

// HGet retrieves a field from a hash
func (c *Client) HGet(key string, field string) (string, error) {
	return c.client.HGet(c.ctx, key, field).Result()
}

// HGetAll retrieves all fields and values from a hash
func (c *Client) HGetAll(key string) (map[string]string, error) {
	return c.client.HGetAll(c.ctx, key).Result()
}

// ZAdd adds one or more members to a sorted set
func (c *Client) ZAdd(key string, members ...redis.Z) error {
	return c.client.ZAdd(c.ctx, key, members...).Err()
}

// ZCard returns the number of members in a sorted set
func (c *Client) ZCard(key string) (int64, error) {
	return c.client.ZCard(c.ctx, key).Result()
}

// ZRemRangeByScore removes members from a sorted set with scores between min and max
func (c *Client) ZRemRangeByScore(key string, min string, max string) error {
	return c.client.ZRemRangeByScore(c.ctx, key, min, max).Err()
}

// ZRangeByScore retrieves members from a sorted set with scores between min and max
func (c *Client) ZRangeByScore(key string, min string, max string) ([]string, error) {
	return c.client.ZRangeByScore(c.ctx, key, &redis.ZRangeBy{
		Min: min,
		Max: max,
	}).Result()
}

// Pipeline returns a Redis pipeline for batch operations
func (c *Client) Pipeline() redis.Pipeliner {
	return c.client.Pipeline()
}

// GetContext returns the context used by the client
func (c *Client) GetContext() context.Context {
	return c.ctx
}

// IsAvailable checks if Redis is available and responsive
func (c *Client) IsAvailable() bool {
	ctx, cancel := context.WithTimeout(c.ctx, 1*time.Second)
	defer cancel()

	if err := c.client.Ping(ctx).Err(); err != nil {
		c.logger.Debug("Redis not available", zap.Error(err))
		return false
	}
	return true
}

// SafeOperation executes a Redis operation with error handling and logging
// Returns true if operation succeeded, false if it failed (but doesn't panic)
func (c *Client) SafeOperation(operation string, fn func() error) bool {
	if err := fn(); err != nil {
		// 区分不同类型的错误
		if err == redis.Nil {
			c.logger.Debug("Redis key not found",
				zap.String("operation", operation))
		} else if err == context.DeadlineExceeded {
			c.logger.Warn("Redis operation timeout",
				zap.String("operation", operation),
				zap.Error(err))
		} else {
			c.logger.Error("Redis operation failed",
				zap.String("operation", operation),
				zap.Error(err))
		}
		return false
	}
	return true
}
