package health

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/pseudocodes/open-md-gateway-go/internal/ctp"
	"github.com/pseudocodes/open-md-gateway-go/internal/redis"
	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// HealthStatus 整体健康状态
type HealthStatus struct {
	Status      string                 `json:"status"`      // "healthy", "degraded", "unhealthy"
	Timestamp   string                 `json:"timestamp"`   // ISO8601 时间戳
	Uptime      string                 `json:"uptime"`      // 运行时间
	Connections ConnectionHealth       `json:"connections"` // CTP 连接健康状态
	WebSocket   WebSocketHealth        `json:"websocket"`   // WebSocket 健康状态
	Redis       RedisHealth            `json:"redis"`       // Redis 健康状态
	Statistics  *stats.Snapshot        `json:"statistics"`  // 统计信息
	Details     map[string]interface{} `json:"details"`     // 额外详细信息
}

// ConnectionHealth CTP 连接健康状态
type ConnectionHealth struct {
	Status               string                   `json:"status"` // "healthy", "degraded", "unhealthy"
	TotalConnections     int                      `json:"total_connections"`
	ActiveConnections    int                      `json:"active_connections"`
	FailedConnections    int                      `json:"failed_connections"`
	AvailableConnections int                      `json:"available_connections"`
	ConnectionDetails    []map[string]interface{} `json:"connection_details"`
}

// WebSocketHealth WebSocket 健康状态
type WebSocketHealth struct {
	Status               string `json:"status"` // "healthy", "degraded", "unhealthy"
	ActiveSessions       int64  `json:"active_sessions"`
	TotalSessions        int64  `json:"total_sessions"`
	DisconnectedSessions int64  `json:"disconnected_sessions"`
}

// RedisHealth Redis 健康状态
type RedisHealth struct {
	Status    string  `json:"status"` // "healthy", "degraded", "unhealthy"
	Connected bool    `json:"connected"`
	Writes    int64   `json:"writes"`
	Reads     int64   `json:"reads"`
	Errors    int64   `json:"errors"`
	ErrorRate float64 `json:"error_rate"` // 错误率百分比
}

// HealthChecker 健康检查器
type HealthChecker struct {
	ctpManager  *ctp.Manager
	redisClient *redis.Client

	// WebSocket 会话计数器（由 WebSocket 服务器提供）
	getSessionCount func() int

	// HTTP 服务器
	httpServer *http.Server

	startTime time.Time
	mu        sync.RWMutex
}

// NewHealthChecker 创建新的健康检查器
func NewHealthChecker(ctpManager *ctp.Manager, wsServer interface{ GetSessionCount() int }, redisClient *redis.Client) *HealthChecker {
	hc := &HealthChecker{
		ctpManager:  ctpManager,
		redisClient: redisClient,
		startTime:   time.Now(),
	}

	if wsServer != nil {
		hc.getSessionCount = wsServer.GetSessionCount
	}

	return hc
}

// Start 启动健康检查 HTTP 服务器
func (h *HealthChecker) Start(addr string) error {
	mux := http.NewServeMux()
	mux.Handle("/health", h)

	h.httpServer = &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	logger.Info("Health check server starting", zap.String("addr", addr))

	if err := h.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}

	return nil
}

// Stop 停止健康检查 HTTP 服务器
func (h *HealthChecker) Stop() error {
	if h.httpServer == nil {
		return nil
	}

	logger.Info("Stopping health check server")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return h.httpServer.Shutdown(ctx)
}

// SetSessionCountFunc 设置获取会话数量的函数
func (h *HealthChecker) SetSessionCountFunc(fn func() int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.getSessionCount = fn
}

// GetStatus 获取整体健康状态
func (h *HealthChecker) GetStatus() *HealthStatus {
	h.mu.RLock()
	defer h.mu.RUnlock()

	// 收集各组件健康状态
	connHealth := h.checkConnectionHealth()
	wsHealth := h.checkWebSocketHealth()
	redisHealth := h.checkRedisHealth()

	// 确定整体状态
	overallStatus := h.determineOverallStatus(connHealth, wsHealth, redisHealth)

	// 获取统计快照
	statsSnapshot := stats.GetSnapshot()

	// 计算运行时间
	uptime := time.Since(h.startTime)

	return &HealthStatus{
		Status:      overallStatus,
		Timestamp:   time.Now().Format(time.RFC3339),
		Uptime:      uptime.String(),
		Connections: connHealth,
		WebSocket:   wsHealth,
		Redis:       redisHealth,
		Statistics:  statsSnapshot,
		Details: map[string]interface{}{
			"start_time": h.startTime.Format(time.RFC3339),
		},
	}
}

// checkConnectionHealth 检查 CTP 连接健康状态
func (h *HealthChecker) checkConnectionHealth() ConnectionHealth {
	if h.ctpManager == nil {
		return ConnectionHealth{
			Status: "unhealthy",
		}
	}

	allConnections := h.ctpManager.GetAllConnections()
	availableConnections := h.ctpManager.GetAvailableConnections()

	totalCount := len(allConnections)
	availableCount := len(availableConnections)

	// 获取统计信息
	statsData := stats.Get()
	activeCount := int(statsData.ActiveConnections.Load())
	failedCount := int(statsData.FailedConnections.Load())

	// 获取连接详情
	connectionDetails := h.ctpManager.GetAllConnectionStatus()

	// 确定连接健康状态
	var status string
	if totalCount == 0 {
		status = "unhealthy"
	} else if availableCount == 0 {
		status = "unhealthy"
	} else if float64(availableCount)/float64(totalCount) < 0.5 {
		status = "degraded"
	} else {
		status = "healthy"
	}

	return ConnectionHealth{
		Status:               status,
		TotalConnections:     totalCount,
		ActiveConnections:    activeCount,
		FailedConnections:    failedCount,
		AvailableConnections: availableCount,
		ConnectionDetails:    connectionDetails,
	}
}

// checkWebSocketHealth 检查 WebSocket 健康状态
func (h *HealthChecker) checkWebSocketHealth() WebSocketHealth {
	statsData := stats.Get()

	activeSessions := statsData.ActiveWebSockets.Load()
	totalSessions := statsData.TotalWebSockets.Load()
	disconnectedSessions := statsData.DisconnectedSockets.Load()

	// 确定 WebSocket 健康状态
	var status string
	if activeSessions == 0 && totalSessions > 0 {
		// 曾经有连接但现在没有，可能是正常的
		status = "healthy"
	} else if activeSessions > 0 {
		status = "healthy"
	} else {
		// 从未有过连接，可能是启动阶段
		status = "healthy"
	}

	return WebSocketHealth{
		Status:               status,
		ActiveSessions:       activeSessions,
		TotalSessions:        totalSessions,
		DisconnectedSessions: disconnectedSessions,
	}
}

// checkRedisHealth 检查 Redis 健康状态
func (h *HealthChecker) checkRedisHealth() RedisHealth {
	if h.redisClient == nil {
		return RedisHealth{
			Status:    "unhealthy",
			Connected: false,
		}
	}

	// 测试 Redis 连接
	connected := true
	if err := h.redisClient.Ping(); err != nil {
		logger.Warn("Redis ping failed", zap.Error(err))
		connected = false
	}

	// 获取统计信息
	statsData := stats.Get()
	writes := statsData.RedisWrites.Load()
	reads := statsData.RedisReads.Load()
	errors := statsData.RedisErrors.Load()

	// 计算错误率
	totalOps := writes + reads
	var errorRate float64
	if totalOps > 0 {
		errorRate = float64(errors) / float64(totalOps) * 100
	}

	// 确定 Redis 健康状态
	var status string
	if !connected {
		status = "unhealthy"
	} else if errorRate > 10 {
		status = "degraded"
	} else {
		status = "healthy"
	}

	return RedisHealth{
		Status:    status,
		Connected: connected,
		Writes:    writes,
		Reads:     reads,
		Errors:    errors,
		ErrorRate: errorRate,
	}
}

// determineOverallStatus 确定整体健康状态
func (h *HealthChecker) determineOverallStatus(
	connHealth ConnectionHealth,
	wsHealth WebSocketHealth,
	redisHealth RedisHealth,
) string {
	// 如果 CTP 连接不健康，整体不健康
	if connHealth.Status == "unhealthy" {
		return "unhealthy"
	}

	// 如果 Redis 不健康，整体降级（因为可以继续运行）
	if redisHealth.Status == "unhealthy" {
		return "degraded"
	}

	// 如果任何组件降级，整体降级
	if connHealth.Status == "degraded" || wsHealth.Status == "degraded" || redisHealth.Status == "degraded" {
		return "degraded"
	}

	// 所有组件健康
	return "healthy"
}

// ServeHTTP 实现 http.Handler 接口，提供 /health HTTP 端点
func (h *HealthChecker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// 只允许 GET 请求
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// 获取健康状态
	status := h.GetStatus()

	// 设置响应头
	w.Header().Set("Content-Type", "application/json")

	// 根据健康状态设置 HTTP 状态码
	switch status.Status {
	case "healthy":
		w.WriteHeader(http.StatusOK)
	case "degraded":
		w.WriteHeader(http.StatusOK) // 降级但仍可用
	case "unhealthy":
		w.WriteHeader(http.StatusServiceUnavailable)
	default:
		w.WriteHeader(http.StatusInternalServerError)
	}

	// 编码并发送响应
	if err := json.NewEncoder(w).Encode(status); err != nil {
		logger.Error("Failed to encode health status", zap.Error(err))
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return
	}

	logger.Debug("Health check request served",
		zap.String("status", status.Status),
		zap.String("remote_addr", r.RemoteAddr))
}

// GetConnectionHealth 获取连接健康状态（用于外部查询）
func (h *HealthChecker) GetConnectionHealth() ConnectionHealth {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.checkConnectionHealth()
}

// GetWebSocketHealth 获取 WebSocket 健康状态（用于外部查询）
func (h *HealthChecker) GetWebSocketHealth() WebSocketHealth {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.checkWebSocketHealth()
}

// GetRedisHealth 获取 Redis 健康状态（用于外部查询）
func (h *HealthChecker) GetRedisHealth() RedisHealth {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.checkRedisHealth()
}
