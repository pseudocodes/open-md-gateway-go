package ctp

import (
	"fmt"
	"sync"
	"time"

	"github.com/pseudocodes/open-md-gateway-go/internal/config"
	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// ConnectionStatus 连接状态
type ConnectionStatus int

const (
	StatusDisconnected ConnectionStatus = iota
	StatusConnecting
	StatusConnected
	StatusLoggedIn
	StatusError
)

// String 返回连接状态的字符串表示
func (s ConnectionStatus) String() string {
	switch s {
	case StatusDisconnected:
		return "Disconnected"
	case StatusConnecting:
		return "Connecting"
	case StatusConnected:
		return "Connected"
	case StatusLoggedIn:
		return "LoggedIn"
	case StatusError:
		return "Error"
	default:
		return "Unknown"
	}
}

// Connection 表示单个 CTP 连接
type Connection struct {
	ID     string
	Config config.ConnectionConfig
	API    *MdAPI
	Status ConnectionStatus

	// 连接质量指标
	Quality       int // 0-100
	ErrorCount    int
	LastHeartbeat time.Time
	ConnectedAt   time.Time

	// 重试统计
	RetryCount    int
	LastRetryTime time.Time

	// 订阅管理
	SubscribedInsts map[string]bool

	// 事件处理
	eventChan chan Event
	stopChan  chan struct{}

	// 状态锁
	mu sync.RWMutex
}

// NewConnection 创建新的 CTP 连接
func NewConnection(cfg config.ConnectionConfig) (*Connection, error) {
	if cfg.ConnectionID == "" {
		return nil, fmt.Errorf("connection ID cannot be empty")
	}

	conn := &Connection{
		ID:              cfg.ConnectionID,
		Config:          cfg,
		Status:          StatusDisconnected,
		Quality:         100,
		SubscribedInsts: make(map[string]bool),
		eventChan:       make(chan Event, 1000),
		stopChan:        make(chan struct{}),
		LastHeartbeat:   time.Now(),
	}

	logger.Info("Connection created",
		zap.String("connection_id", conn.ID),
		zap.String("front_addr", cfg.FrontAddr))

	return conn, nil
}

// Start 启动连接
func (c *Connection) Start() error {
	c.mu.Lock()
	if c.Status != StatusDisconnected && c.Status != StatusError {
		c.mu.Unlock()
		return fmt.Errorf("connection already started")
	}
	c.Status = StatusConnecting
	c.mu.Unlock()

	logger.Info("Starting connection",
		zap.String("connection_id", c.ID))

	// 创建流目录路径
	flowPath := fmt.Sprintf("ctpflow/%s/", c.ID)

	// 创建 MdAPI
	api, err := NewMdAPI(c.ID, flowPath, c.Config.FrontAddr)
	if err != nil {
		c.mu.Lock()
		c.Status = StatusError
		c.ErrorCount++
		c.mu.Unlock()
		return fmt.Errorf("failed to create MdAPI: %w", err)
	}

	c.mu.Lock()
	c.API = api
	c.mu.Unlock()

	// 启动事件处理循环
	go c.eventLoop()

	// 连接到 CTP
	if err := api.Connect(); err != nil {
		c.mu.Lock()
		c.Status = StatusError
		c.ErrorCount++
		c.mu.Unlock()
		stats.IncrementFailedConnections()
		return fmt.Errorf("failed to connect: %w", err)
	}

	return nil
}

// Stop 停止连接
func (c *Connection) Stop() error {
	c.mu.Lock()
	if c.Status == StatusDisconnected {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	logger.Info("Stopping connection",
		zap.String("connection_id", c.ID))

	// 发送停止信号
	close(c.stopChan)

	// 释放 API
	c.mu.Lock()
	if c.API != nil {
		c.API.Release()
		c.API = nil
	}
	c.Status = StatusDisconnected
	c.mu.Unlock()

	return nil
}

// Restart 重启连接
func (c *Connection) Restart() error {
	logger.Info("Restarting connection",
		zap.String("connection_id", c.ID))

	if err := c.Stop(); err != nil {
		return fmt.Errorf("failed to stop connection: %w", err)
	}

	// 等待一段时间
	time.Sleep(2 * time.Second)

	// 重置状态并记录重试
	c.mu.Lock()
	c.stopChan = make(chan struct{})
	c.eventChan = make(chan Event, 1000)
	c.ErrorCount = 0
	c.Quality = 100
	c.RetryCount++
	c.LastRetryTime = time.Now()
	c.mu.Unlock()

	logger.Info("Connection restart attempt",
		zap.String("connection_id", c.ID),
		zap.Int("retry_count", c.RetryCount))

	if err := c.Start(); err != nil {
		return fmt.Errorf("failed to start connection: %w", err)
	}

	return nil
}

// SubscribeInstrument 订阅合约
func (c *Connection) SubscribeInstrument(instrumentID string) error {
	c.mu.RLock()
	if c.Status != StatusLoggedIn {
		c.mu.RUnlock()
		return fmt.Errorf("connection not logged in")
	}

	// 检查是否已订阅
	if c.SubscribedInsts[instrumentID] {
		c.mu.RUnlock()
		return nil
	}

	// 检查订阅数量限制
	if c.Config.MaxSubscriptions > 0 && len(c.SubscribedInsts) >= c.Config.MaxSubscriptions {
		c.mu.RUnlock()
		return fmt.Errorf("max subscriptions reached: %d", c.Config.MaxSubscriptions)
	}

	api := c.API
	c.mu.RUnlock()

	// 订阅
	if err := api.SubscribeMarketData([]string{instrumentID}); err != nil {
		return fmt.Errorf("failed to subscribe: %w", err)
	}

	// 添加到订阅列表
	c.mu.Lock()
	c.SubscribedInsts[instrumentID] = true
	c.mu.Unlock()

	logger.Debug("Instrument subscribed",
		zap.String("connection_id", c.ID),
		zap.String("instrument_id", instrumentID))

	return nil
}

// UnsubscribeInstrument 取消订阅合约
func (c *Connection) UnsubscribeInstrument(instrumentID string) error {
	c.mu.RLock()
	if c.Status != StatusLoggedIn {
		c.mu.RUnlock()
		return fmt.Errorf("connection not logged in")
	}

	// 检查是否已订阅
	if !c.SubscribedInsts[instrumentID] {
		c.mu.RUnlock()
		return nil
	}

	api := c.API
	c.mu.RUnlock()

	// 取消订阅
	if err := api.UnsubscribeMarketData([]string{instrumentID}); err != nil {
		return fmt.Errorf("failed to unsubscribe: %w", err)
	}

	// 从订阅列表移除
	c.mu.Lock()
	delete(c.SubscribedInsts, instrumentID)
	c.mu.Unlock()

	logger.Debug("Instrument unsubscribed",
		zap.String("connection_id", c.ID),
		zap.String("instrument_id", instrumentID))

	return nil
}

// GetSubscribedInstruments 获取已订阅的合约列表
func (c *Connection) GetSubscribedInstruments() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	instruments := make([]string, 0, len(c.SubscribedInsts))
	for inst := range c.SubscribedInsts {
		instruments = append(instruments, inst)
	}

	return instruments
}

// GetSubscriptionCount 获取订阅数量
func (c *Connection) GetSubscriptionCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.SubscribedInsts)
}

// IsAvailable 检查连接是否可用
func (c *Connection) IsAvailable() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if !c.Config.Enabled {
		return false
	}

	if c.Status != StatusLoggedIn {
		return false
	}

	// 检查订阅数量限制
	if c.Config.MaxSubscriptions > 0 && len(c.SubscribedInsts) >= c.Config.MaxSubscriptions {
		return false
	}

	return true
}

// UpdateQuality 更新连接质量分数
func (c *Connection) UpdateQuality() {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 基础分数
	quality := 100

	// 根据错误数量降低分数
	if c.ErrorCount > 0 {
		quality -= c.ErrorCount * 10
		if quality < 0 {
			quality = 0
		}
	}

	// 根据心跳时间降低分数
	timeSinceHeartbeat := time.Since(c.LastHeartbeat)
	if timeSinceHeartbeat > 60*time.Second {
		quality -= 20
	} else if timeSinceHeartbeat > 30*time.Second {
		quality -= 10
	}

	// 根据状态调整分数
	if c.Status != StatusLoggedIn {
		quality = 0
	}

	c.Quality = quality
}

// GetEventChan 获取事件通道
func (c *Connection) GetEventChan() <-chan Event {
	return c.eventChan
}

// eventLoop 事件处理循环
func (c *Connection) eventLoop() {
	logger.Debug("Event loop started",
		zap.String("connection_id", c.ID))

	defer func() {
		logger.Debug("Event loop stopped",
			zap.String("connection_id", c.ID))
	}()

	c.mu.RLock()
	apiEventChan := c.API.GetEventChan()
	c.mu.RUnlock()

	for {
		select {
		case event := <-apiEventChan:
			c.handleEvent(event)
		case <-c.stopChan:
			return
		}
	}
}

// handleEvent 处理事件
func (c *Connection) handleEvent(event Event) {
	switch event.Type {
	case EventFrontConnected:
		c.mu.Lock()
		c.Status = StatusConnected
		c.ConnectedAt = time.Now()
		c.LastHeartbeat = time.Now()
		c.mu.Unlock()

		stats.IncrementActiveConnections()

		logger.Info("Connection established",
			zap.String("connection_id", c.ID))

	case EventFrontDisconnected:
		c.mu.Lock()
		c.Status = StatusDisconnected
		c.ErrorCount++
		c.mu.Unlock()

		stats.DecrementActiveConnections()
		stats.IncrementFailedConnections()

		logger.Warn("Connection lost",
			zap.String("connection_id", c.ID))

	case EventUserLogin:
		loginEvent := event.Data.(UserLoginEvent)
		if loginEvent.Success {
			c.mu.Lock()
			c.Status = StatusLoggedIn
			c.LastHeartbeat = time.Now()
			c.mu.Unlock()

			logger.Info("Login successful",
				zap.String("connection_id", c.ID))
		} else {
			c.mu.Lock()
			c.Status = StatusError
			c.ErrorCount++
			c.mu.Unlock()

			stats.Get().IncrementCTPErrors()

			logger.Error("Login failed",
				zap.String("connection_id", c.ID),
				zap.Int("error_id", loginEvent.ErrorID),
				zap.String("error_msg", loginEvent.ErrorMsg))
		}

	case EventMarketData:
		c.mu.Lock()
		c.LastHeartbeat = time.Now()
		c.mu.Unlock()

		stats.IncrementMarketDataReceived()

	case EventSubscribeResponse:
		subEvent := event.Data.(SubscribeResponseEvent)
		if !subEvent.Success {
			c.mu.Lock()
			c.ErrorCount++
			// 从订阅列表移除失败的订阅
			delete(c.SubscribedInsts, subEvent.InstrumentID)
			c.mu.Unlock()

			stats.Get().IncrementFailedSubscriptions()
			stats.Get().IncrementCTPErrors()
		}

	case EventUnsubscribeResponse:
		// 取消订阅响应处理

	case EventError:
		c.mu.Lock()
		c.ErrorCount++
		c.mu.Unlock()

		stats.Get().IncrementCTPErrors()

		errorEvent := event.Data.(ErrorEvent)
		logger.Error("CTP error received",
			zap.String("connection_id", c.ID),
			zap.Int("error_id", errorEvent.ErrorID),
			zap.String("error_msg", errorEvent.ErrorMsg))
	}

	// 更新连接质量
	c.UpdateQuality()

	// 转发事件到外部
	select {
	case c.eventChan <- event:
	default:
		logger.Warn("Event channel full, dropping event",
			zap.String("connection_id", c.ID),
			zap.String("event_type", event.Type.String()))
	}
}

// GetStatus 获取连接状态信息
func (c *Connection) GetStatus() map[string]interface{} {
	c.mu.RLock()
	defer c.mu.RUnlock()

	status := map[string]interface{}{
		"connection_id":     c.ID,
		"status":            c.Status.String(),
		"quality":           c.Quality,
		"error_count":       c.ErrorCount,
		"retry_count":       c.RetryCount,
		"subscriptions":     len(c.SubscribedInsts),
		"max_subscriptions": c.Config.MaxSubscriptions,
		"last_heartbeat":    c.LastHeartbeat.Format(time.RFC3339),
		"connected_at":      c.ConnectedAt.Format(time.RFC3339),
		"enabled":           c.Config.Enabled,
	}

	if !c.LastRetryTime.IsZero() {
		status["last_retry_time"] = c.LastRetryTime.Format(time.RFC3339)
	}

	return status
}
