package dispatcher

import (
	"fmt"
	"sync"

	"github.com/pseudocodes/open-md-gateway-go/internal/ctp"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// Dispatcher 订阅分发器
type Dispatcher struct {
	ctpManager *ctp.Manager

	// 订阅映射
	globalSubscriptions     map[string]*SubscriptionInfo // instrument_id -> SubscriptionInfo
	sessionSubscriptions    map[string]map[string]bool   // session_id -> instrument_ids
	connectionSubscriptions map[string]map[string]bool   // connection_id -> instrument_ids

	// 负载均衡器
	loadBalancer *LoadBalancer

	// 配置
	maxRetries int

	// 状态锁
	mu sync.RWMutex
}

// NewDispatcher 创建新的订阅分发器
func NewDispatcher(ctpManager *ctp.Manager, strategy LoadBalanceStrategy) *Dispatcher {
	return &Dispatcher{
		ctpManager:              ctpManager,
		globalSubscriptions:     make(map[string]*SubscriptionInfo),
		sessionSubscriptions:    make(map[string]map[string]bool),
		connectionSubscriptions: make(map[string]map[string]bool),
		loadBalancer:            NewLoadBalancer(strategy),
		maxRetries:              3,
	}
}

// AddSubscription 添加订阅
// 智能订阅管理：如果合约已被订阅，只添加会话到订阅者列表，不创建重复的 CTP 订阅
func (d *Dispatcher) AddSubscription(sessionID, instrumentID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	logger.Debug("Adding subscription",
		zap.String("session_id", sessionID),
		zap.String("instrument_id", instrumentID))

	// 检查是否已存在全局订阅
	if info, exists := d.globalSubscriptions[instrumentID]; exists {
		// 订阅已存在，只需添加会话
		info.AddSession(sessionID)

		// 更新会话订阅映射
		if d.sessionSubscriptions[sessionID] == nil {
			d.sessionSubscriptions[sessionID] = make(map[string]bool)
		}
		d.sessionSubscriptions[sessionID][instrumentID] = true

		logger.Info("Added session to existing subscription",
			zap.String("session_id", sessionID),
			zap.String("instrument_id", instrumentID),
			zap.String("connection_id", info.AssignedConnectionID),
			zap.Int("total_sessions", info.SessionCount()))

		return nil
	}

	// 选择连接
	availableConns := d.ctpManager.GetAvailableConnections()
	if len(availableConns) == 0 {
		return fmt.Errorf("no available connections")
	}

	selectedConn := d.loadBalancer.SelectConnection(availableConns, instrumentID)
	if selectedConn == nil {
		return fmt.Errorf("failed to select connection")
	}

	// 创建新的订阅信息
	info := NewSubscriptionInfo(instrumentID, selectedConn.ID, sessionID)
	d.globalSubscriptions[instrumentID] = info

	// 更新会话订阅映射
	if d.sessionSubscriptions[sessionID] == nil {
		d.sessionSubscriptions[sessionID] = make(map[string]bool)
	}
	d.sessionSubscriptions[sessionID][instrumentID] = true

	// 更新连接订阅映射
	if d.connectionSubscriptions[selectedConn.ID] == nil {
		d.connectionSubscriptions[selectedConn.ID] = make(map[string]bool)
	}
	d.connectionSubscriptions[selectedConn.ID][instrumentID] = true

	logger.Info("Created new subscription",
		zap.String("session_id", sessionID),
		zap.String("instrument_id", instrumentID),
		zap.String("connection_id", selectedConn.ID))

	// 执行订阅
	if err := d.executeSubscription(selectedConn, instrumentID, info); err != nil {
		// 订阅失败，清理状态
		delete(d.globalSubscriptions, instrumentID)
		delete(d.sessionSubscriptions[sessionID], instrumentID)
		delete(d.connectionSubscriptions[selectedConn.ID], instrumentID)

		return fmt.Errorf("failed to execute subscription: %w", err)
	}

	return nil
}

// RemoveSubscription 移除订阅
// 智能取消订阅：只有当最后一个会话取消订阅时，才向 CTP 发送取消订阅请求
func (d *Dispatcher) RemoveSubscription(sessionID, instrumentID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	logger.Debug("Removing subscription",
		zap.String("session_id", sessionID),
		zap.String("instrument_id", instrumentID))

	// 检查全局订阅是否存在
	info, exists := d.globalSubscriptions[instrumentID]
	if !exists {
		logger.Warn("Subscription not found",
			zap.String("session_id", sessionID),
			zap.String("instrument_id", instrumentID))
		return nil
	}

	// 从订阅信息中移除会话
	removed := info.RemoveSession(sessionID)
	if !removed {
		logger.Warn("Session not found in subscription",
			zap.String("session_id", sessionID),
			zap.String("instrument_id", instrumentID))
	}

	// 从会话订阅映射中移除
	if sessions, exists := d.sessionSubscriptions[sessionID]; exists {
		delete(sessions, instrumentID)
		if len(sessions) == 0 {
			delete(d.sessionSubscriptions, sessionID)
		}
	}

	// 检查是否还有其他会话订阅此合约
	if info.SessionCount() == 0 {
		// 没有会话订阅了，执行取消订阅
		logger.Info("Last session unsubscribed, cancelling CTP subscription",
			zap.String("instrument_id", instrumentID),
			zap.String("connection_id", info.AssignedConnectionID))

		// 获取连接
		conn, exists := d.ctpManager.GetConnection(info.AssignedConnectionID)
		if exists {
			// 执行取消订阅
			if err := d.executeUnsubscription(conn, instrumentID, info); err != nil {
				logger.Error("Failed to execute unsubscription",
					zap.String("instrument_id", instrumentID),
					zap.String("connection_id", info.AssignedConnectionID),
					zap.Error(err))
			}
		}

		// 从全局订阅映射中移除
		delete(d.globalSubscriptions, instrumentID)

		// 从连接订阅映射中移除
		if connSubs, exists := d.connectionSubscriptions[info.AssignedConnectionID]; exists {
			delete(connSubs, instrumentID)
			if len(connSubs) == 0 {
				delete(d.connectionSubscriptions, info.AssignedConnectionID)
			}
		}
	} else {
		logger.Info("Other sessions still subscribed",
			zap.String("instrument_id", instrumentID),
			zap.Int("remaining_sessions", info.SessionCount()))
	}

	return nil
}

// RemoveAllSubscriptionsForSession 移除会话的所有订阅
// 用于会话断开时清理
func (d *Dispatcher) RemoveAllSubscriptionsForSession(sessionID string) error {
	d.mu.Lock()

	// 获取会话的所有订阅
	instruments, exists := d.sessionSubscriptions[sessionID]
	if !exists || len(instruments) == 0 {
		d.mu.Unlock()
		logger.Debug("No subscriptions found for session",
			zap.String("session_id", sessionID))
		return nil
	}

	// 复制合约列表
	instList := make([]string, 0, len(instruments))
	for inst := range instruments {
		instList = append(instList, inst)
	}

	d.mu.Unlock()

	logger.Info("Removing all subscriptions for session",
		zap.String("session_id", sessionID),
		zap.Int("count", len(instList)))

	// 逐个移除订阅
	for _, inst := range instList {
		if err := d.RemoveSubscription(sessionID, inst); err != nil {
			logger.Error("Failed to remove subscription",
				zap.String("session_id", sessionID),
				zap.String("instrument_id", inst),
				zap.Error(err))
		}
	}

	return nil
}

// GetSubscriptionsForSession 获取会话的所有订阅
func (d *Dispatcher) GetSubscriptionsForSession(sessionID string) []string {
	d.mu.RLock()
	defer d.mu.RUnlock()

	instruments, exists := d.sessionSubscriptions[sessionID]
	if !exists {
		return []string{}
	}

	result := make([]string, 0, len(instruments))
	for inst := range instruments {
		result = append(result, inst)
	}

	return result
}

// GetSessionsForInstrument 获取订阅指定合约的所有会话
func (d *Dispatcher) GetSessionsForInstrument(instrumentID string) []string {
	d.mu.RLock()
	defer d.mu.RUnlock()

	info, exists := d.globalSubscriptions[instrumentID]
	if !exists {
		return []string{}
	}

	// 返回会话列表的副本
	sessions := make([]string, len(info.RequestingSessions))
	copy(sessions, info.RequestingSessions)

	return sessions
}

// GetSubscriptionInfo 获取订阅信息
func (d *Dispatcher) GetSubscriptionInfo(instrumentID string) (*SubscriptionInfo, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	info, exists := d.globalSubscriptions[instrumentID]
	if !exists {
		return nil, false
	}

	// 返回副本
	return info.Clone(), true
}

// GetAllSubscriptions 获取所有订阅信息
func (d *Dispatcher) GetAllSubscriptions() []*SubscriptionInfo {
	d.mu.RLock()
	defer d.mu.RUnlock()

	result := make([]*SubscriptionInfo, 0, len(d.globalSubscriptions))
	for _, info := range d.globalSubscriptions {
		result = append(result, info.Clone())
	}

	return result
}

// GetSubscriptionCount 获取订阅总数
func (d *Dispatcher) GetSubscriptionCount() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.globalSubscriptions)
}

// GetSessionCount 获取会话总数
func (d *Dispatcher) GetSessionCount() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.sessionSubscriptions)
}

// executeSubscription 执行订阅
func (d *Dispatcher) executeSubscription(conn *ctp.Connection, instrumentID string, info *SubscriptionInfo) error {
	// 更新状态为订阅中
	info.UpdateStatus(StatusSubscribing)

	logger.Debug("Executing subscription",
		zap.String("instrument_id", instrumentID),
		zap.String("connection_id", conn.ID))

	// 调用 CTP 连接订阅
	if err := conn.SubscribeInstrument(instrumentID); err != nil {
		info.UpdateStatusWithError(StatusFailed, err.Error())
		logger.Error("Failed to subscribe instrument",
			zap.String("instrument_id", instrumentID),
			zap.String("connection_id", conn.ID),
			zap.Error(err))
		return err
	}

	// 更新状态为活动
	info.UpdateStatus(StatusActive)
	info.ResetRetry()

	logger.Info("Subscription executed successfully",
		zap.String("instrument_id", instrumentID),
		zap.String("connection_id", conn.ID))

	return nil
}

// executeUnsubscription 执行取消订阅
func (d *Dispatcher) executeUnsubscription(conn *ctp.Connection, instrumentID string, info *SubscriptionInfo) error {
	logger.Debug("Executing unsubscription",
		zap.String("instrument_id", instrumentID),
		zap.String("connection_id", conn.ID))

	// 调用 CTP 连接取消订阅
	if err := conn.UnsubscribeInstrument(instrumentID); err != nil {
		logger.Error("Failed to unsubscribe instrument",
			zap.String("instrument_id", instrumentID),
			zap.String("connection_id", conn.ID),
			zap.Error(err))
		return err
	}

	// 更新状态为已取消
	info.UpdateStatus(StatusCancelled)

	logger.Info("Unsubscription executed successfully",
		zap.String("instrument_id", instrumentID),
		zap.String("connection_id", conn.ID))

	return nil
}

// SetLoadBalanceStrategy 设置负载均衡策略
func (d *Dispatcher) SetLoadBalanceStrategy(strategy LoadBalanceStrategy) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.loadBalancer.SetStrategy(strategy)

	logger.Info("Load balance strategy updated",
		zap.String("strategy", strategy.String()))
}

// GetLoadBalanceStrategy 获取负载均衡策略
func (d *Dispatcher) GetLoadBalanceStrategy() LoadBalanceStrategy {
	d.mu.RLock()
	defer d.mu.RUnlock()

	return d.loadBalancer.GetStrategy()
}

// SetMaxRetries 设置最大重试次数
func (d *Dispatcher) SetMaxRetries(maxRetries int) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.maxRetries = maxRetries
}

// GetMaxRetries 获取最大重试次数
func (d *Dispatcher) GetMaxRetries() int {
	d.mu.RLock()
	defer d.mu.RUnlock()

	return d.maxRetries
}

// GetStatistics 获取统计信息
func (d *Dispatcher) GetStatistics() map[string]interface{} {
	d.mu.RLock()
	defer d.mu.RUnlock()

	activeCount := 0
	failedCount := 0
	pendingCount := 0

	for _, info := range d.globalSubscriptions {
		switch info.Status {
		case StatusActive:
			activeCount++
		case StatusFailed:
			failedCount++
		case StatusPending, StatusSubscribing:
			pendingCount++
		}
	}

	return map[string]interface{}{
		"total_subscriptions":   len(d.globalSubscriptions),
		"active_subscriptions":  activeCount,
		"failed_subscriptions":  failedCount,
		"pending_subscriptions": pendingCount,
		"total_sessions":        len(d.sessionSubscriptions),
		"load_balance_strategy": d.loadBalancer.GetStrategy().String(),
	}
}

// HandleConnectionFailure 处理连接故障
// 当连接失败时，将该连接上的所有订阅迁移到其他健康连接
func (d *Dispatcher) HandleConnectionFailure(connectionID string) error {
	d.mu.Lock()

	// 获取该连接上的所有订阅
	instruments, exists := d.connectionSubscriptions[connectionID]
	if !exists || len(instruments) == 0 {
		d.mu.Unlock()
		logger.Info("No subscriptions to migrate for failed connection",
			zap.String("connection_id", connectionID))
		return nil
	}

	// 复制合约列表
	instList := make([]string, 0, len(instruments))
	for inst := range instruments {
		instList = append(instList, inst)
	}

	d.mu.Unlock()

	logger.Warn("Handling connection failure, migrating subscriptions",
		zap.String("connection_id", connectionID),
		zap.Int("subscription_count", len(instList)))

	// 迁移所有订阅
	return d.MigrateSubscriptions(instList, connectionID)
}

// MigrateSubscriptions 将订阅从失败连接迁移到健康连接
func (d *Dispatcher) MigrateSubscriptions(instrumentIDs []string, fromConnectionID string) error {
	logger.Info("Migrating subscriptions",
		zap.String("from_connection", fromConnectionID),
		zap.Int("count", len(instrumentIDs)))

	var errors []error

	for _, instrumentID := range instrumentIDs {
		if err := d.MigrateSubscription(instrumentID, fromConnectionID); err != nil {
			logger.Error("Failed to migrate subscription",
				zap.String("instrument_id", instrumentID),
				zap.String("from_connection", fromConnectionID),
				zap.Error(err))
			errors = append(errors, err)
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to migrate %d subscriptions", len(errors))
	}

	logger.Info("Successfully migrated all subscriptions",
		zap.String("from_connection", fromConnectionID),
		zap.Int("count", len(instrumentIDs)))

	return nil
}

// MigrateSubscription 迁移单个订阅
func (d *Dispatcher) MigrateSubscription(instrumentID, fromConnectionID string) error {
	d.mu.Lock()

	// 获取订阅信息
	info, exists := d.globalSubscriptions[instrumentID]
	if !exists {
		d.mu.Unlock()
		return fmt.Errorf("subscription not found: %s", instrumentID)
	}

	// 检查订阅是否确实在指定连接上
	if info.AssignedConnectionID != fromConnectionID {
		d.mu.Unlock()
		logger.Warn("Subscription not on specified connection",
			zap.String("instrument_id", instrumentID),
			zap.String("expected_connection", fromConnectionID),
			zap.String("actual_connection", info.AssignedConnectionID))
		return nil
	}

	// 选择新连接
	availableConns := d.ctpManager.GetAvailableConnections()
	if len(availableConns) == 0 {
		d.mu.Unlock()
		return fmt.Errorf("no available connections for migration")
	}

	// 过滤掉失败的连接
	filteredConns := make([]*ctp.Connection, 0)
	for _, conn := range availableConns {
		if conn.ID != fromConnectionID {
			filteredConns = append(filteredConns, conn)
		}
	}

	if len(filteredConns) == 0 {
		d.mu.Unlock()
		return fmt.Errorf("no alternative connections available")
	}

	// 选择新连接
	newConn := d.loadBalancer.SelectConnection(filteredConns, instrumentID)
	if newConn == nil {
		d.mu.Unlock()
		return fmt.Errorf("failed to select new connection")
	}

	logger.Info("Migrating subscription to new connection",
		zap.String("instrument_id", instrumentID),
		zap.String("from_connection", fromConnectionID),
		zap.String("to_connection", newConn.ID))

	// 更新订阅信息
	oldConnectionID := info.AssignedConnectionID
	info.AssignedConnectionID = newConn.ID
	info.UpdateStatus(StatusPending)

	// 更新连接订阅映射
	// 从旧连接移除
	if connSubs, exists := d.connectionSubscriptions[oldConnectionID]; exists {
		delete(connSubs, instrumentID)
		if len(connSubs) == 0 {
			delete(d.connectionSubscriptions, oldConnectionID)
		}
	}

	// 添加到新连接
	if d.connectionSubscriptions[newConn.ID] == nil {
		d.connectionSubscriptions[newConn.ID] = make(map[string]bool)
	}
	d.connectionSubscriptions[newConn.ID][instrumentID] = true

	d.mu.Unlock()

	// 执行新订阅
	if err := d.executeSubscription(newConn, instrumentID, info); err != nil {
		logger.Error("Failed to execute subscription on new connection",
			zap.String("instrument_id", instrumentID),
			zap.String("new_connection", newConn.ID),
			zap.Error(err))

		// 标记为失败，但不回滚
		d.mu.Lock()
		info.UpdateStatusWithError(StatusFailed, err.Error())
		info.IncrementRetry()
		d.mu.Unlock()

		return err
	}

	logger.Info("Successfully migrated subscription",
		zap.String("instrument_id", instrumentID),
		zap.String("from_connection", fromConnectionID),
		zap.String("to_connection", newConn.ID))

	return nil
}

// RetryFailedSubscriptions 重试失败的订阅
func (d *Dispatcher) RetryFailedSubscriptions() error {
	d.mu.Lock()

	// 收集失败的订阅
	failedSubs := make([]*SubscriptionInfo, 0)
	for _, info := range d.globalSubscriptions {
		if info.IsFailed() && info.CanRetry(d.maxRetries) {
			failedSubs = append(failedSubs, info)
		}
	}

	d.mu.Unlock()

	if len(failedSubs) == 0 {
		logger.Debug("No failed subscriptions to retry")
		return nil
	}

	logger.Info("Retrying failed subscriptions",
		zap.Int("count", len(failedSubs)))

	var errors []error

	for _, info := range failedSubs {
		// 获取连接
		conn, exists := d.ctpManager.GetConnection(info.AssignedConnectionID)
		if !exists || !conn.IsAvailable() {
			// 连接不可用，尝试迁移
			logger.Warn("Connection not available for retry, attempting migration",
				zap.String("instrument_id", info.InstrumentID),
				zap.String("connection_id", info.AssignedConnectionID))

			if err := d.MigrateSubscription(info.InstrumentID, info.AssignedConnectionID); err != nil {
				logger.Error("Failed to migrate subscription during retry",
					zap.String("instrument_id", info.InstrumentID),
					zap.Error(err))
				errors = append(errors, err)
			}
			continue
		}

		// 增加重试次数
		d.mu.Lock()
		info.IncrementRetry()
		d.mu.Unlock()

		logger.Info("Retrying subscription",
			zap.String("instrument_id", info.InstrumentID),
			zap.String("connection_id", info.AssignedConnectionID),
			zap.Int("retry_count", info.RetryCount))

		// 执行订阅
		if err := d.executeSubscription(conn, info.InstrumentID, info); err != nil {
			logger.Error("Retry failed",
				zap.String("instrument_id", info.InstrumentID),
				zap.String("connection_id", info.AssignedConnectionID),
				zap.Int("retry_count", info.RetryCount),
				zap.Error(err))
			errors = append(errors, err)
		} else {
			logger.Info("Retry successful",
				zap.String("instrument_id", info.InstrumentID),
				zap.String("connection_id", info.AssignedConnectionID))
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to retry %d subscriptions", len(errors))
	}

	return nil
}

// GetFailedSubscriptions 获取所有失败的订阅
func (d *Dispatcher) GetFailedSubscriptions() []*SubscriptionInfo {
	d.mu.RLock()
	defer d.mu.RUnlock()

	failed := make([]*SubscriptionInfo, 0)
	for _, info := range d.globalSubscriptions {
		if info.IsFailed() {
			failed = append(failed, info.Clone())
		}
	}

	return failed
}

// GetSubscriptionsForConnection 获取指定连接上的所有订阅
func (d *Dispatcher) GetSubscriptionsForConnection(connectionID string) []string {
	d.mu.RLock()
	defer d.mu.RUnlock()

	instruments, exists := d.connectionSubscriptions[connectionID]
	if !exists {
		return []string{}
	}

	result := make([]string, 0, len(instruments))
	for inst := range instruments {
		result = append(result, inst)
	}

	return result
}
