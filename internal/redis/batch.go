package redis

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"
)

// BatchWriter 批量写入器
// 收集一批行情数据后批量写入 Redis，提高性能
type BatchWriter struct {
	client *Client
	logger *zap.Logger

	// 配置
	batchSize    int           // 批量大小
	flushTimeout time.Duration // 刷新超时

	// 运行时状态
	items    []StoreItem
	mu       sync.Mutex
	stopChan chan struct{}
	wg       sync.WaitGroup

	// 统计信息
	batchesWritten int64
	itemsWritten   int64
	writeErrors    int64
}

// BatchWriterConfig 批量写入器配置
type BatchWriterConfig struct {
	BatchSize    int           // 批量大小，默认 100
	FlushTimeout time.Duration // 刷新超时，默认 1 秒
	Logger       *zap.Logger   // 日志记录器
}

// DefaultBatchWriterConfig 返回默认配置
func DefaultBatchWriterConfig() BatchWriterConfig {
	return BatchWriterConfig{
		BatchSize:    100,
		FlushTimeout: 1 * time.Second,
	}
}

// NewBatchWriter 创建新的批量写入器
func NewBatchWriter(client *Client, config BatchWriterConfig) *BatchWriter {
	if config.BatchSize <= 0 {
		config.BatchSize = 100
	}
	if config.FlushTimeout <= 0 {
		config.FlushTimeout = 1 * time.Second
	}
	if config.Logger == nil {
		config.Logger = zap.NewNop()
	}

	bw := &BatchWriter{
		client:       client,
		logger:       config.Logger,
		batchSize:    config.BatchSize,
		flushTimeout: config.FlushTimeout,
		items:        make([]StoreItem, 0, config.BatchSize),
		stopChan:     make(chan struct{}),
	}

	return bw
}

// Start 启动批量写入器
func (bw *BatchWriter) Start() {
	bw.logger.Info("Starting batch writer",
		zap.Int("batch_size", bw.batchSize),
		zap.Duration("flush_timeout", bw.flushTimeout))

	bw.wg.Add(1)
	go bw.flushLoop()

	bw.logger.Info("Batch writer started")
}

// flushLoop 定期刷新批量数据
func (bw *BatchWriter) flushLoop() {
	defer bw.wg.Done()

	ticker := time.NewTicker(bw.flushTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			// 定期刷新
			bw.flush()
		case <-bw.stopChan:
			// 停止前最后一次刷新
			bw.flush()
			bw.logger.Info("Batch writer stopped")
			return
		}
	}
}

// Add 添加项目到批量队列
// 如果达到批量大小，自动刷新
func (bw *BatchWriter) Add(item StoreItem) {
	bw.mu.Lock()
	defer bw.mu.Unlock()

	bw.items = append(bw.items, item)

	// 如果达到批量大小，立即刷新
	if len(bw.items) >= bw.batchSize {
		bw.flushLocked()
	}
}

// AddMarketData 添加行情数据到批量队列
// 便捷方法，自动创建 StoreItem
func (bw *BatchWriter) AddMarketData(instrumentID string, data map[string]interface{}, timestampMs int64, historical bool) {
	item := StoreItem{
		InstrumentID: instrumentID,
		Data:         data,
		TimestampMs:  timestampMs,
		Historical:   historical,
	}
	bw.Add(item)
}

// flush 刷新批量数据（带锁）
func (bw *BatchWriter) flush() {
	bw.mu.Lock()
	defer bw.mu.Unlock()

	bw.flushLocked()
}

// flushLocked 刷新批量数据（不带锁，调用者需要持有锁）
func (bw *BatchWriter) flushLocked() {
	if len(bw.items) == 0 {
		return
	}

	// 复制项目列表
	items := make([]StoreItem, len(bw.items))
	copy(items, bw.items)

	// 清空当前列表
	bw.items = bw.items[:0]

	// 异步写入（不阻塞）
	go bw.writeItems(items)
}

// writeItems 写入项目到 Redis
func (bw *BatchWriter) writeItems(items []StoreItem) {
	if len(items) == 0 {
		return
	}

	startTime := time.Now()

	// 使用 StoreBatch 批量写入
	if err := bw.client.StoreBatch(items); err != nil {
		bw.logger.Error("Failed to write batch",
			zap.Int("item_count", len(items)),
			zap.Error(err))
		bw.writeErrors++
		return
	}

	// 更新统计
	bw.batchesWritten++
	bw.itemsWritten += int64(len(items))

	duration := time.Since(startTime)
	bw.logger.Debug("Batch written",
		zap.Int("item_count", len(items)),
		zap.Duration("duration", duration))
}

// Stop 停止批量写入器
// 等待所有待处理的数据写入完成
func (bw *BatchWriter) Stop() {
	bw.logger.Info("Stopping batch writer")

	// 发送停止信号
	close(bw.stopChan)

	// 等待刷新循环完成
	bw.wg.Wait()

	bw.logger.Info("Batch writer stopped",
		zap.Int64("batches_written", bw.batchesWritten),
		zap.Int64("items_written", bw.itemsWritten),
		zap.Int64("write_errors", bw.writeErrors))
}

// StopWithTimeout 停止批量写入器，带超时
func (bw *BatchWriter) StopWithTimeout(timeout time.Duration) bool {
	bw.logger.Info("Stopping batch writer with timeout",
		zap.Duration("timeout", timeout))

	// 发送停止信号
	close(bw.stopChan)

	// 等待刷新循环完成或超时
	done := make(chan struct{})
	go func() {
		bw.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
		bw.logger.Info("Batch writer stopped gracefully",
			zap.Int64("batches_written", bw.batchesWritten),
			zap.Int64("items_written", bw.itemsWritten),
			zap.Int64("write_errors", bw.writeErrors))
		return true
	case <-timer.C:
		bw.logger.Warn("Batch writer stop timeout",
			zap.Duration("timeout", timeout))
		return false
	}
}

// Stats 返回批量写入器的统计信息
func (bw *BatchWriter) Stats() BatchWriterStats {
	bw.mu.Lock()
	defer bw.mu.Unlock()

	return BatchWriterStats{
		BatchSize:      bw.batchSize,
		FlushTimeout:   bw.flushTimeout,
		PendingItems:   len(bw.items),
		BatchesWritten: bw.batchesWritten,
		ItemsWritten:   bw.itemsWritten,
		WriteErrors:    bw.writeErrors,
	}
}

// BatchWriterStats 批量写入器统计信息
type BatchWriterStats struct {
	BatchSize      int           // 批量大小
	FlushTimeout   time.Duration // 刷新超时
	PendingItems   int           // 待处理项目数
	BatchesWritten int64         // 已写入批次数
	ItemsWritten   int64         // 已写入项目数
	WriteErrors    int64         // 写入错误数
}

// IsHealthy 检查批量写入器是否健康
func (bw *BatchWriter) IsHealthy() bool {
	stats := bw.Stats()

	// 如果没有写入任何数据，认为健康
	if stats.ItemsWritten == 0 {
		return true
	}

	// 如果错误率超过 10%，认为不健康
	errorRate := float64(stats.WriteErrors) / float64(stats.BatchesWritten)
	return errorRate < 0.1
}

// Flush 手动刷新所有待处理的数据
func (bw *BatchWriter) Flush() {
	bw.flush()
}

// PendingCount 返回待处理项目数
func (bw *BatchWriter) PendingCount() int {
	bw.mu.Lock()
	defer bw.mu.Unlock()
	return len(bw.items)
}

// BatchWriterPool 批量写入器池
// 管理多个批量写入器，用于不同的数据流
type BatchWriterPool struct {
	client  *Client
	config  BatchWriterConfig
	writers map[string]*BatchWriter
	mu      sync.RWMutex
}

// NewBatchWriterPool 创建新的批量写入器池
func NewBatchWriterPool(client *Client, config BatchWriterConfig) *BatchWriterPool {
	return &BatchWriterPool{
		client:  client,
		config:  config,
		writers: make(map[string]*BatchWriter),
	}
}

// GetWriter 获取或创建批量写入器
func (p *BatchWriterPool) GetWriter(name string) *BatchWriter {
	p.mu.RLock()
	writer, exists := p.writers[name]
	p.mu.RUnlock()

	if exists {
		return writer
	}

	// 创建新的写入器
	p.mu.Lock()
	defer p.mu.Unlock()

	// 双重检查
	if writer, exists := p.writers[name]; exists {
		return writer
	}

	writer = NewBatchWriter(p.client, p.config)
	writer.Start()
	p.writers[name] = writer

	return writer
}

// StopAll 停止所有批量写入器
func (p *BatchWriterPool) StopAll() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for name, writer := range p.writers {
		writer.Stop()
		delete(p.writers, name)
	}
}

// StopAllWithTimeout 停止所有批量写入器，带超时
func (p *BatchWriterPool) StopAllWithTimeout(timeout time.Duration) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	done := make(chan struct{})
	go func() {
		for name, writer := range p.writers {
			writer.Stop()
			delete(p.writers, name)
		}
		close(done)
	}()

	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}
