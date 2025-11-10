package ctp

import (
	"fmt"
	"sync"
	"time"

	"github.com/pseudocodes/open-md-gateway-go/internal/config"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// Manager 管理多个 CTP 连接
type Manager struct {
	connections map[string]*Connection
	config      *config.Config

	// 健康检查
	healthCheckInterval time.Duration
	healthCheckTicker   *time.Ticker

	// 事件处理
	eventHandlers []EventHandler

	// 控制通道
	stopChan chan struct{}

	// 状态锁
	mu sync.RWMutex
}

// EventHandler 事件处理器接口
type EventHandler interface {
	HandleEvent(event Event)
}

// NewManager 创建新的连接管理器
func NewManager(cfg *config.Config) *Manager {
	return &Manager{
		connections:         make(map[string]*Connection),
		config:              cfg,
		healthCheckInterval: time.Duration(cfg.HealthCheckInterval) * time.Second,
		eventHandlers:       make([]EventHandler, 0),
		stopChan:            make(chan struct{}),
	}
}

// AddConnection 添加连接
func (m *Manager) AddConnection(cfg config.ConnectionConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// 检查连接是否已存在
	if _, exists := m.connections[cfg.ConnectionID]; exists {
		return fmt.Errorf("connection already exists: %s", cfg.ConnectionID)
	}

	// 创建连接
	conn, err := NewConnection(cfg)
	if err != nil {
		return fmt.Errorf("failed to create connection: %w", err)
	}

	m.connections[cfg.ConnectionID] = conn

	logger.Info("Connection added to manager",
		zap.String("connection_id", cfg.ConnectionID))

	return nil
}

// RemoveConnection 移除连接
func (m *Manager) RemoveConnection(connID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	conn, exists := m.connections[connID]
	if !exists {
		return fmt.Errorf("connection not found: %s", connID)
	}

	// 停止连接
	if err := conn.Stop(); err != nil {
		logger.Error("Failed to stop connection",
			zap.String("connection_id", connID),
			zap.Error(err))
	}

	// 从映射中删除
	delete(m.connections, connID)

	logger.Info("Connection removed from manager",
		zap.String("connection_id", connID))

	return nil
}

// StartAllConnections 启动所有连接
func (m *Manager) StartAllConnections() error {
	m.mu.RLock()
	connections := make([]*Connection, 0, len(m.connections))
	for _, conn := range m.connections {
		if conn.Config.Enabled {
			connections = append(connections, conn)
		}
	}
	m.mu.RUnlock()

	logger.Info("Starting all connections",
		zap.Int("count", len(connections)))

	// 启动所有连接
	var wg sync.WaitGroup
	errors := make(chan error, len(connections))

	for _, conn := range connections {
		wg.Add(1)
		go func(c *Connection) {
			defer wg.Done()
			if err := c.Start(); err != nil {
				errors <- fmt.Errorf("failed to start connection %s: %w", c.ID, err)
			} else {
				// 启动事件转发
				go m.forwardEvents(c)
			}
		}(conn)
	}

	wg.Wait()
	close(errors)

	// 收集错误
	var startErrors []error
	for err := range errors {
		startErrors = append(startErrors, err)
	}

	if len(startErrors) > 0 {
		logger.Warn("Some connections failed to start",
			zap.Int("failed_count", len(startErrors)))
		// 返回第一个错误
		return startErrors[0]
	}

	logger.Info("All connections started successfully")
	return nil
}

// StopAllConnections 停止所有连接
func (m *Manager) StopAllConnections() error {
	m.mu.RLock()
	connections := make([]*Connection, 0, len(m.connections))
	for _, conn := range m.connections {
		connections = append(connections, conn)
	}
	m.mu.RUnlock()

	logger.Info("Stopping all connections",
		zap.Int("count", len(connections)))

	// 停止所有连接
	var wg sync.WaitGroup
	for _, conn := range connections {
		wg.Add(1)
		go func(c *Connection) {
			defer wg.Done()
			if err := c.Stop(); err != nil {
				logger.Error("Failed to stop connection",
					zap.String("connection_id", c.ID),
					zap.Error(err))
			}
		}(conn)
	}

	wg.Wait()

	logger.Info("All connections stopped")
	return nil
}

// GetConnection 获取指定连接
func (m *Manager) GetConnection(connID string) (*Connection, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	conn, exists := m.connections[connID]
	return conn, exists
}

// GetAllConnections 获取所有连接
func (m *Manager) GetAllConnections() []*Connection {
	m.mu.RLock()
	defer m.mu.RUnlock()

	connections := make([]*Connection, 0, len(m.connections))
	for _, conn := range m.connections {
		connections = append(connections, conn)
	}

	return connections
}

// GetAvailableConnections 获取所有可用连接
func (m *Manager) GetAvailableConnections() []*Connection {
	m.mu.RLock()
	defer m.mu.RUnlock()

	available := make([]*Connection, 0)
	for _, conn := range m.connections {
		if conn.IsAvailable() {
			available = append(available, conn)
		}
	}

	return available
}

// GetConnectionCount 获取连接数量
func (m *Manager) GetConnectionCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.connections)
}

// GetAvailableConnectionCount 获取可用连接数量
func (m *Manager) GetAvailableConnectionCount() int {
	return len(m.GetAvailableConnections())
}

// StartHealthCheck 启动健康检查循环
func (m *Manager) StartHealthCheck() {
	logger.Info("Starting health check",
		zap.Duration("interval", m.healthCheckInterval))

	m.healthCheckTicker = time.NewTicker(m.healthCheckInterval)

	go func() {
		for {
			select {
			case <-m.healthCheckTicker.C:
				m.checkAllConnections()
			case <-m.stopChan:
				m.healthCheckTicker.Stop()
				return
			}
		}
	}()
}

// StopHealthCheck 停止健康检查
func (m *Manager) StopHealthCheck() {
	if m.healthCheckTicker != nil {
		m.healthCheckTicker.Stop()
	}
}

// checkAllConnections 检查所有连接的健康状况
func (m *Manager) checkAllConnections() {
	connections := m.GetAllConnections()

	logger.Debug("Running health check",
		zap.Int("connection_count", len(connections)))

	for _, conn := range connections {
		// 更新连接质量
		conn.UpdateQuality()

		conn.mu.RLock()
		status := conn.Status
		quality := conn.Quality
		errorCount := conn.ErrorCount
		connID := conn.ID
		conn.mu.RUnlock()

		// 检查连接状态
		if status == StatusError || status == StatusDisconnected {
			logger.Warn("Connection unhealthy",
				zap.String("connection_id", connID),
				zap.String("status", status.String()),
				zap.Int("quality", quality),
				zap.Int("error_count", errorCount))

			// 如果启用了自动故障转移，处理连接故障
			if m.config.AutoFailover {
				go m.handleConnectionFailure(connID)
			}
		} else if quality < 50 {
			logger.Warn("Connection quality degraded",
				zap.String("connection_id", connID),
				zap.Int("quality", quality))
		}
	}
}

// handleConnectionFailure 处理连接故障
func (m *Manager) handleConnectionFailure(connID string) {
	conn, exists := m.GetConnection(connID)
	if !exists {
		return
	}

	logger.Warn("Handling connection failure",
		zap.String("connection_id", connID))

	conn.mu.RLock()
	errorCount := conn.ErrorCount
	conn.mu.RUnlock()

	// 如果错误次数超过最大重试次数，不再重试
	if errorCount > m.config.MaxRetryCount {
		logger.Error("Connection exceeded max retry count",
			zap.String("connection_id", connID),
			zap.Int("error_count", errorCount),
			zap.Int("max_retry", m.config.MaxRetryCount))
		return
	}

	// 尝试重新连接（带退避）
	go m.reconnectWithBackoff(connID)
}

// reconnectWithBackoff 使用指数退避重新连接
// 实现指数退避：1s、2s、4s、8s...最多 60s
func (m *Manager) reconnectWithBackoff(connID string) {
	conn, exists := m.GetConnection(connID)
	if !exists {
		logger.Warn("Connection not found for reconnection",
			zap.String("connection_id", connID))
		return
	}

	// 记录重试状态
	conn.mu.Lock()
	retryState := &RetryState{
		ConnectionID: connID,
		StartTime:    time.Now(),
		Attempts:     0,
		MaxAttempts:  m.config.MaxRetryCount,
	}
	conn.mu.Unlock()

	baseBackoff := 1 * time.Second
	maxBackoff := 60 * time.Second

	for retry := 0; retry < m.config.MaxRetryCount; retry++ {
		retryState.Attempts = retry + 1
		retryState.LastAttempt = time.Now()

		// 计算指数退避时间：1s, 2s, 4s, 8s, 16s, 32s, 60s (max)
		waitTime := baseBackoff * time.Duration(1<<uint(retry))
		if waitTime > maxBackoff {
			waitTime = maxBackoff
		}

		logger.Info("Attempting to reconnect with exponential backoff",
			zap.String("connection_id", connID),
			zap.Int("attempt", retry+1),
			zap.Int("max_attempts", m.config.MaxRetryCount),
			zap.Duration("backoff_time", waitTime),
			zap.Duration("elapsed", time.Since(retryState.StartTime)))

		// 等待退避时间
		time.Sleep(waitTime)

		// 尝试重启连接
		retryState.LastError = nil
		if err := conn.Restart(); err != nil {
			retryState.LastError = err
			logger.Error("Reconnection attempt failed",
				zap.String("connection_id", connID),
				zap.Int("attempt", retry+1),
				zap.Error(err))

			// 如果不是最后一次尝试，继续重试
			if retry < m.config.MaxRetryCount-1 {
				continue
			}
		}

		// 等待连接建立和登录
		maxWait := 10 * time.Second
		checkInterval := 500 * time.Millisecond
		elapsed := time.Duration(0)

		for elapsed < maxWait {
			time.Sleep(checkInterval)
			elapsed += checkInterval

			conn.mu.RLock()
			status := conn.Status
			conn.mu.RUnlock()

			if status == StatusLoggedIn {
				retryState.Success = true
				retryState.EndTime = time.Now()

				logger.Info("Reconnection successful",
					zap.String("connection_id", connID),
					zap.Int("attempt", retry+1),
					zap.Duration("total_time", time.Since(retryState.StartTime)))

				// 重置错误计数
				conn.mu.Lock()
				conn.ErrorCount = 0
				conn.mu.Unlock()

				// 重新启动事件转发
				go m.forwardEvents(conn)

				return
			} else if status == StatusError {
				logger.Warn("Connection entered error state during reconnection",
					zap.String("connection_id", connID),
					zap.String("status", status.String()))
				break
			}
		}

		logger.Warn("Connection did not reach logged-in state within timeout",
			zap.String("connection_id", connID),
			zap.Int("attempt", retry+1),
			zap.Duration("wait_time", maxWait))
	}

	// 所有重试都失败了
	retryState.EndTime = time.Now()
	logger.Error("Failed to reconnect after all retry attempts",
		zap.String("connection_id", connID),
		zap.Int("total_attempts", retryState.Attempts),
		zap.Int("max_attempts", m.config.MaxRetryCount),
		zap.Duration("total_time", time.Since(retryState.StartTime)))

	// 标记连接为永久失败
	conn.mu.Lock()
	conn.Status = StatusError
	conn.mu.Unlock()
}

// RetryState 跟踪重试状态
type RetryState struct {
	ConnectionID string
	StartTime    time.Time
	EndTime      time.Time
	Attempts     int
	MaxAttempts  int
	LastAttempt  time.Time
	LastError    error
	Success      bool
}

// RegisterEventHandler 注册事件处理器
func (m *Manager) RegisterEventHandler(handler EventHandler) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.eventHandlers = append(m.eventHandlers, handler)
}

// forwardEvents 转发连接事件到注册的处理器
func (m *Manager) forwardEvents(conn *Connection) {
	logger.Debug("Starting event forwarding",
		zap.String("connection_id", conn.ID))

	eventChan := conn.GetEventChan()

	for event := range eventChan {
		// 转发到所有注册的处理器
		m.mu.RLock()
		handlers := m.eventHandlers
		m.mu.RUnlock()

		for _, handler := range handlers {
			go handler.HandleEvent(event)
		}
	}

	logger.Debug("Event forwarding stopped",
		zap.String("connection_id", conn.ID))
}

// Stop 停止管理器
func (m *Manager) Stop() error {
	logger.Info("Stopping connection manager")

	// 停止健康检查
	m.StopHealthCheck()

	// 发送停止信号
	close(m.stopChan)

	// 停止所有连接
	if err := m.StopAllConnections(); err != nil {
		return fmt.Errorf("failed to stop all connections: %w", err)
	}

	logger.Info("Connection manager stopped")
	return nil
}

// GetStatistics 获取统计信息
func (m *Manager) GetStatistics() map[string]interface{} {
	connections := m.GetAllConnections()
	available := m.GetAvailableConnections()

	totalSubscriptions := 0
	totalErrors := 0

	for _, conn := range connections {
		conn.mu.RLock()
		totalSubscriptions += len(conn.SubscribedInsts)
		totalErrors += conn.ErrorCount
		conn.mu.RUnlock()
	}

	return map[string]interface{}{
		"total_connections":     len(connections),
		"available_connections": len(available),
		"total_subscriptions":   totalSubscriptions,
		"total_errors":          totalErrors,
	}
}

// GetAllConnectionStatus 获取所有连接的状态
func (m *Manager) GetAllConnectionStatus() []map[string]interface{} {
	connections := m.GetAllConnections()

	statuses := make([]map[string]interface{}, 0, len(connections))
	for _, conn := range connections {
		statuses = append(statuses, conn.GetStatus())
	}

	return statuses
}
