package websocket

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pseudocodes/open-md-gateway-go/internal/dispatcher"
	"github.com/pseudocodes/open-md-gateway-go/internal/redis"
	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// Server WebSocket 服务器
type Server struct {
	addr        string
	dispatcher  *dispatcher.Dispatcher
	redisClient *redis.Client

	// 会话管理
	sessions map[string]*Session
	mu       sync.RWMutex

	// WebSocket 升级器
	upgrader websocket.Upgrader

	// HTTP 服务器
	httpServer *http.Server

	// 停止信号
	stopChan chan struct{}
	wg       sync.WaitGroup
}

// NewServer 创建新的 WebSocket 服务器
func NewServer(addr string, dispatcher *dispatcher.Dispatcher, redisClient *redis.Client) *Server {
	return &Server{
		addr:        addr,
		dispatcher:  dispatcher,
		redisClient: redisClient,
		sessions:    make(map[string]*Session),
		upgrader: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
			CheckOrigin: func(r *http.Request) bool {
				// 允许所有来源（生产环境应该更严格）
				return true
			},
		},
		stopChan: make(chan struct{}),
	}
}

// Start 启动 WebSocket 服务器
func (s *Server) Start() error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleWebSocket)

	s.httpServer = &http.Server{
		Addr:         s.addr,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	logger.Info("WebSocket server starting", zap.String("addr", s.addr))

	// 在 goroutine 中启动服务器
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("WebSocket server error", zap.Error(err))
		}
	}()

	logger.Info("WebSocket server started successfully", zap.String("addr", s.addr))
	return nil
}

// Stop 停止 WebSocket 服务器
func (s *Server) Stop() error {
	logger.Info("Stopping WebSocket server")

	// 发送停止信号
	close(s.stopChan)

	// 关闭所有会话
	s.mu.Lock()
	sessions := make([]*Session, 0, len(s.sessions))
	for _, session := range s.sessions {
		sessions = append(sessions, session)
	}
	s.mu.Unlock()

	for _, session := range sessions {
		session.Close()
	}

	// 关闭 HTTP 服务器
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := s.httpServer.Shutdown(ctx); err != nil {
		logger.Error("Error shutting down HTTP server", zap.Error(err))
		return err
	}

	// 等待所有 goroutine 完成
	s.wg.Wait()

	logger.Info("WebSocket server stopped")
	return nil
}

// handleWebSocket 处理 WebSocket 连接升级
func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	// 升级 HTTP 连接到 WebSocket
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		logger.Error("Failed to upgrade connection", zap.Error(err))
		stats.Get().IncrementWebSocketErrors()
		return
	}

	// 创建新会话
	session := NewSession(conn, s, s.dispatcher)

	// 添加会话到服务器
	s.addSession(session)

	logger.Info("New WebSocket connection",
		zap.String("session_id", session.ID()),
		zap.String("remote_addr", r.RemoteAddr))

	// 启动会话处理
	go session.Run()
}

// addSession 添加会话
func (s *Server) addSession(session *Session) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sessions[session.ID()] = session
	stats.IncrementActiveWebSockets()

	logger.Debug("Session added",
		zap.String("session_id", session.ID()),
		zap.Int("total_sessions", len(s.sessions)))
}

// removeSession 移除会话
func (s *Server) removeSession(sessionID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.sessions[sessionID]; exists {
		delete(s.sessions, sessionID)
		stats.DecrementActiveWebSockets()

		logger.Debug("Session removed",
			zap.String("session_id", sessionID),
			zap.Int("remaining_sessions", len(s.sessions)))
	}
}

// GetSession 获取会话
func (s *Server) GetSession(sessionID string) (*Session, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	session, exists := s.sessions[sessionID]
	return session, exists
}

// GetSessionCount 获取会话总数
func (s *Server) GetSessionCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.sessions)
}

// GetAllSessions 获取所有会话
func (s *Server) GetAllSessions() []*Session {
	s.mu.RLock()
	defer s.mu.RUnlock()

	sessions := make([]*Session, 0, len(s.sessions))
	for _, session := range s.sessions {
		sessions = append(sessions, session)
	}

	return sessions
}

// BroadcastToAll 向所有会话广播消息
func (s *Server) BroadcastToAll(message interface{}) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	s.mu.RLock()
	sessions := make([]*Session, 0, len(s.sessions))
	for _, session := range s.sessions {
		sessions = append(sessions, session)
	}
	s.mu.RUnlock()

	for _, session := range sessions {
		if err := session.Send(data); err != nil {
			logger.Warn("Failed to send broadcast to session",
				zap.String("session_id", session.ID()),
				zap.Error(err))
		}
	}

	return nil
}

// GetStatistics 获取服务器统计信息
func (s *Server) GetStatistics() map[string]interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return map[string]interface{}{
		"active_sessions": len(s.sessions),
		"total_sessions":  stats.Get().TotalWebSockets.Load(),
	}
}
