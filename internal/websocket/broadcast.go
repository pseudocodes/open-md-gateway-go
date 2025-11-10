package websocket

import (
	"time"

	"github.com/pseudocodes/open-md-gateway-go/internal/ctp"
	"github.com/pseudocodes/open-md-gateway-go/internal/dispatcher"
	"github.com/pseudocodes/open-md-gateway-go/internal/redis"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// Type aliases for convenience
type (
	Event                  = ctp.Event
	EventType              = ctp.EventType
	MarketDataEvent        = ctp.MarketDataEvent
	UserLoginEvent         = ctp.UserLoginEvent
	SubscribeResponseEvent = ctp.SubscribeResponseEvent
	Dispatcher             = dispatcher.Dispatcher
	RedisClient            = redis.Client
)

// Event types
const (
	EventMarketData        = ctp.EventMarketData
	EventFrontConnected    = ctp.EventFrontConnected
	EventFrontDisconnected = ctp.EventFrontDisconnected
	EventUserLogin         = ctp.EventUserLogin
	EventSubscribeResponse = ctp.EventSubscribeResponse
)

// BroadcastMarketData 向订阅了指定合约的会话广播行情数据
// 仅向订阅了该合约的会话发送数据
// 同时异步存储到 Redis
func (s *Server) BroadcastMarketData(instrumentID string, data map[string]interface{}) {
	logger.Debug("Broadcasting market data",
		zap.String("instrument_id", instrumentID))

	// 异步存储到 Redis（不阻塞行情处理）
	if s.redisClient != nil {
		go s.storeMarketDataToRedis(instrumentID, data)
	}

	// 获取订阅了该合约的所有会话
	sessions := s.dispatcher.GetSessionsForInstrument(instrumentID)
	if len(sessions) == 0 {
		logger.Debug("No sessions subscribed to instrument",
			zap.String("instrument_id", instrumentID))
		return
	}

	logger.Debug("Broadcasting to sessions",
		zap.String("instrument_id", instrumentID),
		zap.Int("session_count", len(sessions)))

	// 向每个会话发送数据
	successCount := 0
	for _, sessionID := range sessions {
		session, exists := s.GetSession(sessionID)
		if !exists {
			logger.Warn("Session not found",
				zap.String("session_id", sessionID),
				zap.String("instrument_id", instrumentID))
			continue
		}

		// 根据会话的协议类型发送数据
		// 检查会话是否有挂起的 peek 请求（aid 协议）
		if session.IsPendingPeek() {
			// aid 协议：使用差异推送
			session.OnMarketData(instrumentID, data)
			successCount++
		} else {
			// 检查会话是否订阅了该合约
			if session.HasSubscription(instrumentID) {
				// action 协议：主动推送完整数据
				session.OnMarketDataAction(instrumentID, data)
				successCount++
			}
		}
	}

	logger.Debug("Market data broadcast completed",
		zap.String("instrument_id", instrumentID),
		zap.Int("success_count", successCount),
		zap.Int("total_sessions", len(sessions)))
}

// storeMarketDataToRedis 异步存储行情数据到 Redis
// Redis 失败时记录日志但不中断处理
func (s *Server) storeMarketDataToRedis(instrumentID string, data map[string]interface{}) {
	// 存储最新报价
	if err := s.redisClient.StoreLatestQuote(instrumentID, data); err != nil {
		logger.Warn("Failed to store latest quote to Redis",
			zap.String("instrument_id", instrumentID),
			zap.Error(err))
		// 不返回错误，继续处理
	}

	// 存储历史 tick 数据
	// 从数据中提取时间戳
	var timestampMs int64
	if ts, ok := data["timestamp"].(int64); ok {
		timestampMs = ts
	} else if ts, ok := data["timestamp"].(float64); ok {
		timestampMs = int64(ts)
	} else {
		// 如果没有时间戳，使用当前时间
		timestampMs = time.Now().UnixMilli()
	}

	if err := s.redisClient.StoreHistoricalTick(instrumentID, timestampMs, data); err != nil {
		logger.Warn("Failed to store historical tick to Redis",
			zap.String("instrument_id", instrumentID),
			zap.Error(err))
		// 不返回错误，继续处理
	}
}

// CacheMarketData 缓存行情数据
// 用于 aid 协议的 peek_message 机制
func (s *Server) CacheMarketData(instrumentID string, data map[string]interface{}) {
	logger.Debug("Caching market data",
		zap.String("instrument_id", instrumentID))

	// 获取订阅了该合约的所有会话
	sessions := s.dispatcher.GetSessionsForInstrument(instrumentID)
	if len(sessions) == 0 {
		return
	}

	// 为每个会话缓存数据
	for _, sessionID := range sessions {
		session, exists := s.GetSession(sessionID)
		if !exists {
			continue
		}

		// 缓存数据到会话
		session.CacheMarketData(instrumentID, data)
	}

	logger.Debug("Market data cached",
		zap.String("instrument_id", instrumentID),
		zap.Int("session_count", len(sessions)))
}

// BroadcastMarketDataToSession 向指定会话广播行情数据
func (s *Server) BroadcastMarketDataToSession(sessionID, instrumentID string, data map[string]interface{}) error {
	session, exists := s.GetSession(sessionID)
	if !exists {
		logger.Warn("Session not found for broadcast",
			zap.String("session_id", sessionID),
			zap.String("instrument_id", instrumentID))
		return nil
	}

	// 检查会话是否订阅了该合约
	if !session.HasSubscription(instrumentID) {
		logger.Debug("Session not subscribed to instrument",
			zap.String("session_id", sessionID),
			zap.String("instrument_id", instrumentID))
		return nil
	}

	// 根据会话状态发送数据
	if session.IsPendingPeek() {
		// aid 协议
		session.OnMarketData(instrumentID, data)
	} else {
		// action 协议
		session.OnMarketDataAction(instrumentID, data)
	}

	return nil
}

// NotifySubscriptionChange 通知订阅变更
// 当订阅状态改变时，可以通知相关会话
func (s *Server) NotifySubscriptionChange(sessionID, instrumentID, status string) {
	session, exists := s.GetSession(sessionID)
	if !exists {
		return
	}

	notification := map[string]interface{}{
		"type":          "subscription_change",
		"instrument_id": instrumentID,
		"status":        status,
	}

	if err := session.sendJSON(notification); err != nil {
		logger.Error("Failed to send subscription change notification",
			zap.String("session_id", sessionID),
			zap.String("instrument_id", instrumentID),
			zap.Error(err))
	}
}

// GetSubscriptionStatistics 获取订阅统计信息
func (s *Server) GetSubscriptionStatistics() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	totalSubscriptions := 0
	for _, session := range s.sessions {
		totalSubscriptions += session.GetSubscriptionCount()
	}

	return map[string]interface{}{
		"total_sessions":      len(s.sessions),
		"total_subscriptions": totalSubscriptions,
	}
}

// CleanupInactiveSessions 清理不活跃的会话
// 可以定期调用此方法清理僵尸会话
func (s *Server) CleanupInactiveSessions() {
	s.mu.RLock()
	sessions := make([]*Session, 0, len(s.sessions))
	for _, session := range s.sessions {
		sessions = append(sessions, session)
	}
	s.mu.RUnlock()

	cleanedCount := 0
	for _, session := range sessions {
		// 检查会话是否仍然活跃
		// 这里可以添加更复杂的逻辑，比如检查最后活动时间
		select {
		case <-session.stopChan:
			// 会话已关闭
			s.removeSession(session.ID())
			cleanedCount++
		default:
			// 会话仍然活跃
		}
	}

	if cleanedCount > 0 {
		logger.Info("Cleaned up inactive sessions",
			zap.Int("count", cleanedCount))
	}
}

// Broadcaster 行情数据广播器
// 实现 CTP EventHandler 接口，将 CTP 事件转换为 WebSocket 广播
type Broadcaster struct {
	server      *Server
	dispatcher  *Dispatcher
	redisClient *RedisClient
}

// NewBroadcaster 创建新的广播器
func NewBroadcaster(server *Server, dispatcher *Dispatcher, redisClient *RedisClient) *Broadcaster {
	return &Broadcaster{
		server:      server,
		dispatcher:  dispatcher,
		redisClient: redisClient,
	}
}

// HandleEvent 处理 CTP 事件
func (b *Broadcaster) HandleEvent(event Event) {
	switch event.Type {
	case EventMarketData:
		// 处理行情数据事件
		if mdEvent, ok := event.Data.(MarketDataEvent); ok {
			b.server.BroadcastMarketData(mdEvent.InstrumentID, mdEvent.Data)
		}
	case EventFrontConnected:
		logger.Debug("CTP front connected event received",
			zap.String("connection_id", event.ConnectionID))
	case EventFrontDisconnected:
		logger.Warn("CTP front disconnected event received",
			zap.String("connection_id", event.ConnectionID))
	case EventUserLogin:
		if loginEvent, ok := event.Data.(UserLoginEvent); ok {
			if loginEvent.Success {
				logger.Info("CTP user login successful",
					zap.String("connection_id", event.ConnectionID))
			} else {
				logger.Error("CTP user login failed",
					zap.String("connection_id", event.ConnectionID),
					zap.String("error", loginEvent.ErrorMsg))
			}
		}
	case EventSubscribeResponse:
		if subEvent, ok := event.Data.(SubscribeResponseEvent); ok {
			if subEvent.Success {
				logger.Debug("CTP subscription successful",
					zap.String("connection_id", event.ConnectionID),
					zap.String("instrument_id", subEvent.InstrumentID))
			} else {
				logger.Error("CTP subscription failed",
					zap.String("connection_id", event.ConnectionID),
					zap.String("instrument_id", subEvent.InstrumentID),
					zap.String("error", subEvent.ErrorMsg))
			}
		}
	}
}
