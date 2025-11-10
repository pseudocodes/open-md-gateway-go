package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const (
	// MaxHistoricalTicks is the maximum number of historical ticks to keep per instrument
	MaxHistoricalTicks = 100000
	// HistoricalDataRetention is how long to keep historical data
	HistoricalDataRetention = 48 * time.Hour // 2 days
)

// StoreItem represents a single item to be stored in Redis
type StoreItem struct {
	Key          string
	InstrumentID string
	Data         map[string]interface{}
	TimestampMs  int64
	Historical   bool
}

// StoreLatestQuote stores the latest quote for an instrument
// The data is stored as a JSON string with key: {instrument_id}
// 实现降级策略：Redis 失败时记录日志但不中断服务
func (c *Client) StoreLatestQuote(instrumentID string, data map[string]interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		c.logger.Error("Failed to marshal quote data",
			zap.String("instrument_id", instrumentID),
			zap.Error(err))
		return fmt.Errorf("failed to marshal quote data: %w", err)
	}

	// 使用带超时的上下文
	ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
	defer cancel()

	if err := c.client.Set(ctx, instrumentID, jsonData, 0).Err(); err != nil {
		// 区分错误类型
		if err == context.DeadlineExceeded {
			c.logger.Warn("Redis write timeout (continuing without storage)",
				zap.String("instrument_id", instrumentID),
				zap.String("operation", "StoreLatestQuote"))
		} else {
			c.logger.Warn("Failed to store latest quote (continuing without storage)",
				zap.String("instrument_id", instrumentID),
				zap.Error(err))
		}
		stats.Get().IncrementRedisErrors()
		// 不返回错误，允许服务继续运行
		return nil
	}

	stats.Get().IncrementRedisWrites()
	return nil
}

// StoreHistoricalTick stores a historical tick in a sorted set
// The data is stored in a ZSet with key: history:{instrument_id}
// The score is the timestamp in milliseconds
// 实现降级策略：Redis 失败时记录日志但不中断服务
func (c *Client) StoreHistoricalTick(instrumentID string, timestampMs int64, data map[string]interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		c.logger.Error("Failed to marshal historical tick",
			zap.String("instrument_id", instrumentID),
			zap.Error(err))
		return fmt.Errorf("failed to marshal historical tick: %w", err)
	}

	key := fmt.Sprintf("history:%s", instrumentID)

	// 使用带超时的上下文
	ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
	defer cancel()

	// Add to sorted set
	if err := c.client.ZAdd(ctx, key, redis.Z{
		Score:  float64(timestampMs),
		Member: jsonData,
	}).Err(); err != nil {
		// 区分错误类型
		if err == context.DeadlineExceeded {
			c.logger.Warn("Redis write timeout (continuing without storage)",
				zap.String("instrument_id", instrumentID),
				zap.String("operation", "StoreHistoricalTick"))
		} else {
			c.logger.Warn("Failed to store historical tick (continuing without storage)",
				zap.String("instrument_id", instrumentID),
				zap.Error(err))
		}
		stats.Get().IncrementRedisErrors()
		// 不返回错误，允许服务继续运行
		return nil
	}

	stats.Get().IncrementRedisWrites()

	// Check if cleanup is needed (非关键操作，失败不影响主流程)
	cleanupCtx, cleanupCancel := context.WithTimeout(c.ctx, 1*time.Second)
	defer cleanupCancel()

	count, err := c.client.ZCard(cleanupCtx, key).Result()
	if err != nil {
		c.logger.Debug("Failed to get ZSet cardinality for cleanup",
			zap.String("key", key),
			zap.Error(err))
		// Don't return error, cleanup is not critical
		return nil
	}

	// If we have too many entries, clean up old data
	if count > MaxHistoricalTicks {
		if err := c.cleanupOldHistoricalData(key); err != nil {
			c.logger.Debug("Failed to cleanup old historical data",
				zap.String("key", key),
				zap.Error(err))
			// Don't return error, cleanup failure shouldn't stop processing
		}
	}

	return nil
}

// cleanupOldHistoricalData removes historical data older than the retention period
func (c *Client) cleanupOldHistoricalData(key string) error {
	cutoffTime := time.Now().Add(-HistoricalDataRetention).UnixMilli()

	// 使用带超时的上下文
	ctx, cancel := context.WithTimeout(c.ctx, 3*time.Second)
	defer cancel()

	removed, err := c.client.ZRemRangeByScore(ctx, key, "-inf", fmt.Sprintf("%d", cutoffTime)).Result()
	if err != nil {
		if err == context.DeadlineExceeded {
			c.logger.Debug("Cleanup timeout (will retry later)",
				zap.String("key", key))
		} else {
			c.logger.Debug("Failed to remove old data (will retry later)",
				zap.String("key", key),
				zap.Error(err))
		}
		return fmt.Errorf("failed to remove old data: %w", err)
	}

	if removed > 0 {
		c.logger.Info("Cleaned up old historical data",
			zap.String("key", key),
			zap.Int64("removed_count", removed))
	}

	return nil
}

// GetLatestQuote retrieves the latest quote for an instrument
func (c *Client) GetLatestQuote(instrumentID string) (map[string]interface{}, error) {
	data, err := c.client.Get(c.ctx, instrumentID).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, fmt.Errorf("quote not found for instrument: %s", instrumentID)
		}
		stats.Get().IncrementRedisErrors()
		return nil, fmt.Errorf("failed to get latest quote: %w", err)
	}

	stats.Get().IncrementRedisReads()

	var result map[string]interface{}
	if err := json.Unmarshal([]byte(data), &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal quote data: %w", err)
	}

	return result, nil
}

// GetHistoricalTicks retrieves historical ticks for an instrument within a time range
func (c *Client) GetHistoricalTicks(instrumentID string, startMs, endMs int64) ([]map[string]interface{}, error) {
	key := fmt.Sprintf("history:%s", instrumentID)

	data, err := c.client.ZRangeByScore(c.ctx, key, &redis.ZRangeBy{
		Min: fmt.Sprintf("%d", startMs),
		Max: fmt.Sprintf("%d", endMs),
	}).Result()
	if err != nil {
		stats.Get().IncrementRedisErrors()
		return nil, fmt.Errorf("failed to get historical ticks: %w", err)
	}

	stats.Get().IncrementRedisReads()

	results := make([]map[string]interface{}, 0, len(data))
	for _, item := range data {
		var tick map[string]interface{}
		if err := json.Unmarshal([]byte(item), &tick); err != nil {
			c.logger.Warn("Failed to unmarshal historical tick",
				zap.String("instrument_id", instrumentID),
				zap.Error(err))
			continue
		}
		results = append(results, tick)
	}

	return results, nil
}

// StoreBatch stores multiple items in a single pipeline operation
// This is more efficient than storing items one by one
// 实现降级策略：Redis 失败时记录日志但不中断服务
func (c *Client) StoreBatch(items []StoreItem) error {
	if len(items) == 0 {
		return nil
	}

	// 使用带超时的上下文
	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()

	pipe := c.client.Pipeline()

	for _, item := range items {
		jsonData, err := json.Marshal(item.Data)
		if err != nil {
			c.logger.Error("Failed to marshal batch item",
				zap.String("instrument_id", item.InstrumentID),
				zap.Error(err))
			continue
		}

		// Store latest quote
		pipe.Set(ctx, item.InstrumentID, jsonData, 0)

		// Store historical tick if requested
		if item.Historical {
			histKey := fmt.Sprintf("history:%s", item.InstrumentID)
			pipe.ZAdd(ctx, histKey, redis.Z{
				Score:  float64(item.TimestampMs),
				Member: jsonData,
			})
		}
	}

	// Execute pipeline
	_, err := pipe.Exec(ctx)
	if err != nil {
		// 区分错误类型
		if err == context.DeadlineExceeded {
			c.logger.Warn("Batch storage timeout (continuing without storage)",
				zap.Int("item_count", len(items)))
		} else {
			c.logger.Warn("Failed to execute batch storage (continuing without storage)",
				zap.Int("item_count", len(items)),
				zap.Error(err))
		}
		stats.Get().IncrementRedisErrors()
		// 不返回错误，允许服务继续运行
		return nil
	}

	// Count writes (each item has at least one write, plus historical if requested)
	writeCount := int64(len(items))
	for _, item := range items {
		if item.Historical {
			writeCount++
		}
	}
	for i := int64(0); i < writeCount; i++ {
		stats.Get().IncrementRedisWrites()
	}

	c.logger.Debug("Batch storage completed",
		zap.Int("item_count", len(items)))

	return nil
}

// DeleteInstrumentData deletes all data for an instrument (both latest and historical)
func (c *Client) DeleteInstrumentData(instrumentID string) error {
	histKey := fmt.Sprintf("history:%s", instrumentID)

	pipe := c.client.Pipeline()
	pipe.Del(c.ctx, instrumentID)
	pipe.Del(c.ctx, histKey)

	_, err := pipe.Exec(c.ctx)
	if err != nil {
		return fmt.Errorf("failed to delete instrument data: %w", err)
	}

	c.logger.Info("Deleted instrument data",
		zap.String("instrument_id", instrumentID))

	return nil
}

// GetHistoricalTickCount returns the number of historical ticks for an instrument
func (c *Client) GetHistoricalTickCount(instrumentID string) (int64, error) {
	key := fmt.Sprintf("history:%s", instrumentID)
	return c.client.ZCard(c.ctx, key).Result()
}
