package websocket

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/pseudocodes/open-md-gateway-go/internal/dispatcher"
	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

const (
	// 写入超时
	writeWait = 10 * time.Second

	// 读取超时（pong 等待时间）
	pongWait = 60 * time.Second

	// Ping 周期（必须小于 pongWait）
	pingPeriod = (pongWait * 9) / 10

	// 最大消息大小
	maxMessageSize = 512 * 1024 // 512KB
)

// Session WebSocket 会话
type Session struct {
	id         string
	conn       *websocket.Conn
	server     *Server
	dispatcher *dispatcher.Dispatcher

	// 订阅管理
	subscriptions map[string]bool
	subMu         sync.RWMutex

	// aid 协议相关
	pendingPeek  bool
	lastSentData map[string]interface{}
	dataMu       sync.RWMutex

	// 行情数据缓存（用于 peek_message）
	cachedMarketData map[string]interface{}
	cacheMu          sync.RWMutex

	// 消息发送通道
	sendChan chan []byte

	// 停止信号
	stopChan chan struct{}
	once     sync.Once

	// 创建时间
	createdAt time.Time
}

// NewSession 创建新会话
func NewSession(conn *websocket.Conn, server *Server, dispatcher *dispatcher.Dispatcher) *Session {
	return &Session{
		id:               generateSessionID(),
		conn:             conn,
		server:           server,
		dispatcher:       dispatcher,
		subscriptions:    make(map[string]bool),
		lastSentData:     make(map[string]interface{}),
		cachedMarketData: make(map[string]interface{}),
		sendChan:         make(chan []byte, 256),
		stopChan:         make(chan struct{}),
		createdAt:        time.Now(),
	}
}

// generateSessionID 生成唯一的会话 ID
func generateSessionID() string {
	return uuid.New().String()
}

// ID 获取会话 ID
func (s *Session) ID() string {
	return s.id
}

// Run 启动会话处理循环
func (s *Session) Run() {
	defer s.cleanup()

	// 设置连接参数
	s.conn.SetReadLimit(maxMessageSize)
	s.conn.SetReadDeadline(time.Now().Add(pongWait))
	s.conn.SetPongHandler(func(string) error {
		s.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	// 启动写入循环
	go s.writeLoop()

	// 启动读取循环（阻塞）
	s.readLoop()
}

// readLoop 读取客户端消息
func (s *Session) readLoop() {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("Panic in readLoop",
				zap.String("session_id", s.id),
				zap.Any("panic", r))
			stats.Get().IncrementWebSocketErrors()
		}
	}()

	for {
		select {
		case <-s.stopChan:
			return
		default:
		}

		_, message, err := s.conn.ReadMessage()
		if err != nil {
			// 区分不同类型的错误
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				logger.Info("Client closed connection normally",
					zap.String("session_id", s.id))
			} else if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				logger.Warn("WebSocket unexpected close",
					zap.String("session_id", s.id),
					zap.Error(err))
				stats.Get().IncrementWebSocketErrors()
			} else {
				logger.Error("WebSocket read error",
					zap.String("session_id", s.id),
					zap.Error(err))
				stats.Get().IncrementWebSocketErrors()
			}
			return
		}

		stats.Get().IncrementTotalMessages()

		// 处理消息（带错误恢复）
		if err := s.handleMessage(message); err != nil {
			logger.Warn("Message handling error",
				zap.String("session_id", s.id),
				zap.Error(err))
			// 错误已经在 handleMessage 中发送给客户端
		}
	}
}

// writeLoop 发送消息到客户端
func (s *Session) writeLoop() {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("Panic in writeLoop",
				zap.String("session_id", s.id),
				zap.Any("panic", r))
			stats.Get().IncrementWebSocketErrors()
		}
	}()

	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()

	for {
		select {
		case message, ok := <-s.sendChan:
			if err := s.conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
				logger.Error("Failed to set write deadline",
					zap.String("session_id", s.id),
					zap.Error(err))
				return
			}

			if !ok {
				// 通道已关闭，发送关闭消息
				if err := s.conn.WriteMessage(websocket.CloseMessage, []byte{}); err != nil {
					logger.Debug("Failed to send close message",
						zap.String("session_id", s.id),
						zap.Error(err))
				}
				return
			}

			if err := s.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					logger.Debug("Connection closed while writing",
						zap.String("session_id", s.id))
				} else {
					logger.Error("Failed to write message",
						zap.String("session_id", s.id),
						zap.Error(err))
					stats.Get().IncrementWebSocketErrors()
				}
				return
			}

		case <-ticker.C:
			if err := s.conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
				logger.Error("Failed to set write deadline for ping",
					zap.String("session_id", s.id),
					zap.Error(err))
				return
			}

			if err := s.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				logger.Debug("Failed to send ping",
					zap.String("session_id", s.id),
					zap.Error(err))
				return
			}

		case <-s.stopChan:
			return
		}
	}
}

// handleMessage 处理接收到的消息
func (s *Session) handleMessage(message []byte) error {
	// 验证消息不为空
	if len(message) == 0 {
		s.sendErrorResponse("Empty message received")
		return fmt.Errorf("empty message")
	}

	// 验证消息大小
	if len(message) > maxMessageSize {
		s.sendErrorResponse("Message too large")
		return fmt.Errorf("message exceeds maximum size: %d bytes", len(message))
	}

	// 解析 JSON
	var msg map[string]interface{}
	if err := json.Unmarshal(message, &msg); err != nil {
		s.sendErrorResponse(fmt.Sprintf("Invalid JSON format: %v", err))
		stats.Get().IncrementWebSocketErrors()
		return fmt.Errorf("invalid JSON: %w", err)
	}

	logger.Debug("Received message",
		zap.String("session_id", s.id),
		zap.Int("message_size", len(message)))

	// 检测协议类型
	if aid, ok := msg["aid"].(string); ok {
		if err := s.handleAidProtocol(aid, msg); err != nil {
			s.sendErrorResponse(fmt.Sprintf("Aid protocol error: %v", err))
			return err
		}
		return nil
	} else if action, ok := msg["action"].(string); ok {
		if err := s.handleActionProtocol(action, msg); err != nil {
			s.sendErrorResponse(fmt.Sprintf("Action protocol error: %v", err))
			return err
		}
		return nil
	}

	// 未知协议
	s.sendErrorResponse("Unknown protocol: missing 'aid' or 'action' field")
	stats.Get().IncrementWebSocketErrors()
	return fmt.Errorf("unknown protocol: missing 'aid' or 'action' field")
}

// cleanup 清理会话资源
func (s *Session) cleanup() {
	s.once.Do(func() {
		logger.Info("Cleaning up session",
			zap.String("session_id", s.id),
			zap.Duration("duration", time.Since(s.createdAt)))

		// 关闭停止通道
		close(s.stopChan)

		// 移除所有订阅
		if err := s.dispatcher.RemoveAllSubscriptionsForSession(s.id); err != nil {
			logger.Error("Failed to remove subscriptions during cleanup",
				zap.String("session_id", s.id),
				zap.Error(err))
		}

		// 关闭 WebSocket 连接
		s.conn.Close()

		// 从服务器移除会话
		s.server.removeSession(s.id)

		logger.Debug("Session cleanup completed",
			zap.String("session_id", s.id))
	})
}

// Close 关闭会话
func (s *Session) Close() {
	s.cleanup()
}

// Send 发送原始字节消息
func (s *Session) Send(data []byte) error {
	select {
	case s.sendChan <- data:
		return nil
	case <-s.stopChan:
		return fmt.Errorf("session closed")
	case <-time.After(5 * time.Second):
		return fmt.Errorf("send timeout")
	}
}

// sendJSON 发送 JSON 消息
func (s *Session) sendJSON(v interface{}) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("failed to marshal JSON: %w", err)
	}

	return s.Send(data)
}

// sendError 发送错误消息（向后兼容）
func (s *Session) sendError(errMsg string) {
	s.sendErrorResponse(errMsg)
}

// sendErrorResponse 发送标准化的错误响应
func (s *Session) sendErrorResponse(errMsg string) {
	response := map[string]interface{}{
		"aid":       "rtn_data",
		"error":     errMsg,
		"timestamp": time.Now().UnixMilli(),
	}

	if err := s.sendJSON(response); err != nil {
		logger.Error("Failed to send error message",
			zap.String("session_id", s.id),
			zap.String("error_msg", errMsg),
			zap.Error(err))
		stats.Get().IncrementWebSocketErrors()
	}
}

// AddSubscription 添加订阅（内部使用）
func (s *Session) AddSubscription(instrumentID string) {
	s.subMu.Lock()
	defer s.subMu.Unlock()

	s.subscriptions[instrumentID] = true
}

// RemoveSubscription 移除订阅（内部使用）
func (s *Session) RemoveSubscription(instrumentID string) {
	s.subMu.Lock()
	defer s.subMu.Unlock()

	delete(s.subscriptions, instrumentID)
}

// HasSubscription 检查是否订阅了指定合约
func (s *Session) HasSubscription(instrumentID string) bool {
	s.subMu.RLock()
	defer s.subMu.RUnlock()

	return s.subscriptions[instrumentID]
}

// GetSubscriptions 获取所有订阅
func (s *Session) GetSubscriptions() []string {
	s.subMu.RLock()
	defer s.subMu.RUnlock()

	subs := make([]string, 0, len(s.subscriptions))
	for inst := range s.subscriptions {
		subs = append(subs, inst)
	}

	return subs
}

// GetSubscriptionCount 获取订阅数量
func (s *Session) GetSubscriptionCount() int {
	s.subMu.RLock()
	defer s.subMu.RUnlock()

	return len(s.subscriptions)
}

// SetPendingPeek 设置挂起的 peek 请求
func (s *Session) SetPendingPeek(pending bool) {
	s.dataMu.Lock()
	defer s.dataMu.Unlock()

	s.pendingPeek = pending
}

// IsPendingPeek 检查是否有挂起的 peek 请求
func (s *Session) IsPendingPeek() bool {
	s.dataMu.RLock()
	defer s.dataMu.RUnlock()

	return s.pendingPeek
}

// GetLastSentData 获取上次发送的数据
func (s *Session) GetLastSentData(instrumentID string) (interface{}, bool) {
	s.dataMu.RLock()
	defer s.dataMu.RUnlock()

	data, exists := s.lastSentData[instrumentID]
	return data, exists
}

// SetLastSentData 设置上次发送的数据
func (s *Session) SetLastSentData(instrumentID string, data interface{}) {
	s.dataMu.Lock()
	defer s.dataMu.Unlock()

	s.lastSentData[instrumentID] = data
}

// CacheMarketData 缓存行情数据
func (s *Session) CacheMarketData(instrumentID string, data interface{}) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()

	s.cachedMarketData[instrumentID] = data
}

// GetCachedMarketData 获取缓存的行情数据
func (s *Session) GetCachedMarketData(instrumentID string) (interface{}, bool) {
	s.cacheMu.RLock()
	defer s.cacheMu.RUnlock()

	data, exists := s.cachedMarketData[instrumentID]
	return data, exists
}

// ClearCachedMarketData 清除缓存的行情数据
func (s *Session) ClearCachedMarketData() {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()

	s.cachedMarketData = make(map[string]interface{})
}

// GetInfo 获取会话信息
func (s *Session) GetInfo() map[string]interface{} {
	return map[string]interface{}{
		"session_id":         s.id,
		"created_at":         s.createdAt.Format(time.RFC3339),
		"uptime":             time.Since(s.createdAt).String(),
		"subscription_count": s.GetSubscriptionCount(),
		"pending_peek":       s.IsPendingPeek(),
	}
}
