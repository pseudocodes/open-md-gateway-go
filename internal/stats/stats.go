package stats

import (
	"sync/atomic"
	"time"
)

// Statistics 系统统计信息
type Statistics struct {
	// 连接统计
	ActiveConnections atomic.Int64
	TotalConnections  atomic.Int64
	FailedConnections atomic.Int64

	// WebSocket 统计
	ActiveWebSockets    atomic.Int64
	TotalWebSockets     atomic.Int64
	DisconnectedSockets atomic.Int64

	// 消息统计
	TotalMessages       atomic.Int64
	MarketDataReceived  atomic.Int64
	MarketDataSent      atomic.Int64
	SubscribeRequests   atomic.Int64
	UnsubscribeRequests atomic.Int64

	// 订阅统计
	ActiveSubscriptions atomic.Int64
	TotalSubscriptions  atomic.Int64
	FailedSubscriptions atomic.Int64

	// Redis 统计
	RedisWrites atomic.Int64
	RedisReads  atomic.Int64
	RedisErrors atomic.Int64

	// 错误统计
	TotalErrors     atomic.Int64
	CTPerrors       atomic.Int64
	WebSocketErrors atomic.Int64

	// 启动时间
	StartTime time.Time
}

// globalStats 全局统计实例
var globalStats *Statistics

// Init 初始化统计系统
func Init() *Statistics {
	globalStats = &Statistics{
		StartTime: time.Now(),
	}
	return globalStats
}

// Get 获取全局统计实例
func Get() *Statistics {
	if globalStats == nil {
		return Init()
	}
	return globalStats
}

// CTP 连接相关统计

// IncrementActiveConnections 增加活跃连接数
func (s *Statistics) IncrementActiveConnections() {
	s.ActiveConnections.Add(1)
	s.TotalConnections.Add(1)
}

// DecrementActiveConnections 减少活跃连接数
func (s *Statistics) DecrementActiveConnections() {
	s.ActiveConnections.Add(-1)
}

// IncrementFailedConnections 增加失败连接数
func (s *Statistics) IncrementFailedConnections() {
	s.FailedConnections.Add(1)
}

// WebSocket 相关统计

// IncrementActiveWebSockets 增加活跃 WebSocket 连接数
func (s *Statistics) IncrementActiveWebSockets() {
	s.ActiveWebSockets.Add(1)
	s.TotalWebSockets.Add(1)
}

// DecrementActiveWebSockets 减少活跃 WebSocket 连接数
func (s *Statistics) DecrementActiveWebSockets() {
	s.ActiveWebSockets.Add(-1)
	s.DisconnectedSockets.Add(1)
}

// 消息相关统计

// IncrementTotalMessages 增加总消息数
func (s *Statistics) IncrementTotalMessages() {
	s.TotalMessages.Add(1)
}

// IncrementMarketDataReceived 增加接收的行情数据数
func (s *Statistics) IncrementMarketDataReceived() {
	s.MarketDataReceived.Add(1)
}

// IncrementMarketDataSent 增加发送的行情数据数
func (s *Statistics) IncrementMarketDataSent() {
	s.MarketDataSent.Add(1)
}

// IncrementSubscribeRequests 增加订阅请求数
func (s *Statistics) IncrementSubscribeRequests() {
	s.SubscribeRequests.Add(1)
}

// IncrementUnsubscribeRequests 增加取消订阅请求数
func (s *Statistics) IncrementUnsubscribeRequests() {
	s.UnsubscribeRequests.Add(1)
}

// 订阅相关统计

// IncrementActiveSubscriptions 增加活跃订阅数
func (s *Statistics) IncrementActiveSubscriptions() {
	s.ActiveSubscriptions.Add(1)
	s.TotalSubscriptions.Add(1)
}

// DecrementActiveSubscriptions 减少活跃订阅数
func (s *Statistics) DecrementActiveSubscriptions() {
	s.ActiveSubscriptions.Add(-1)
}

// IncrementFailedSubscriptions 增加失败订阅数
func (s *Statistics) IncrementFailedSubscriptions() {
	s.FailedSubscriptions.Add(1)
}

// Redis 相关统计

// IncrementRedisWrites 增加 Redis 写入次数
func (s *Statistics) IncrementRedisWrites() {
	s.RedisWrites.Add(1)
}

// IncrementRedisReads 增加 Redis 读取次数
func (s *Statistics) IncrementRedisReads() {
	s.RedisReads.Add(1)
}

// IncrementRedisErrors 增加 Redis 错误次数
func (s *Statistics) IncrementRedisErrors() {
	s.RedisErrors.Add(1)
}

// 错误相关统计

// IncrementTotalErrors 增加总错误数
func (s *Statistics) IncrementTotalErrors() {
	s.TotalErrors.Add(1)
}

// IncrementCTPErrors 增加 CTP 错误数
func (s *Statistics) IncrementCTPErrors() {
	s.CTPerrors.Add(1)
	s.TotalErrors.Add(1)
}

// IncrementWebSocketErrors 增加 WebSocket 错误数
func (s *Statistics) IncrementWebSocketErrors() {
	s.WebSocketErrors.Add(1)
	s.TotalErrors.Add(1)
}

// Snapshot 统计快照（用于序列化）
type Snapshot struct {
	// 连接统计
	ActiveConnections int64 `json:"active_connections"`
	TotalConnections  int64 `json:"total_connections"`
	FailedConnections int64 `json:"failed_connections"`

	// WebSocket 统计
	ActiveWebSockets    int64 `json:"active_websockets"`
	TotalWebSockets     int64 `json:"total_websockets"`
	DisconnectedSockets int64 `json:"disconnected_sockets"`

	// 消息统计
	TotalMessages       int64 `json:"total_messages"`
	MarketDataReceived  int64 `json:"market_data_received"`
	MarketDataSent      int64 `json:"market_data_sent"`
	SubscribeRequests   int64 `json:"subscribe_requests"`
	UnsubscribeRequests int64 `json:"unsubscribe_requests"`

	// 订阅统计
	ActiveSubscriptions int64 `json:"active_subscriptions"`
	TotalSubscriptions  int64 `json:"total_subscriptions"`
	FailedSubscriptions int64 `json:"failed_subscriptions"`

	// Redis 统计
	RedisWrites int64 `json:"redis_writes"`
	RedisReads  int64 `json:"redis_reads"`
	RedisErrors int64 `json:"redis_errors"`

	// 错误统计
	TotalErrors     int64 `json:"total_errors"`
	CTPerrors       int64 `json:"ctp_errors"`
	WebSocketErrors int64 `json:"websocket_errors"`

	// 运行时间
	Uptime    string `json:"uptime"`
	StartTime string `json:"start_time"`
}

// GetSnapshot 获取当前统计快照
func (s *Statistics) GetSnapshot() *Snapshot {
	uptime := time.Since(s.StartTime)

	return &Snapshot{
		ActiveConnections: s.ActiveConnections.Load(),
		TotalConnections:  s.TotalConnections.Load(),
		FailedConnections: s.FailedConnections.Load(),

		ActiveWebSockets:    s.ActiveWebSockets.Load(),
		TotalWebSockets:     s.TotalWebSockets.Load(),
		DisconnectedSockets: s.DisconnectedSockets.Load(),

		TotalMessages:       s.TotalMessages.Load(),
		MarketDataReceived:  s.MarketDataReceived.Load(),
		MarketDataSent:      s.MarketDataSent.Load(),
		SubscribeRequests:   s.SubscribeRequests.Load(),
		UnsubscribeRequests: s.UnsubscribeRequests.Load(),

		ActiveSubscriptions: s.ActiveSubscriptions.Load(),
		TotalSubscriptions:  s.TotalSubscriptions.Load(),
		FailedSubscriptions: s.FailedSubscriptions.Load(),

		RedisWrites: s.RedisWrites.Load(),
		RedisReads:  s.RedisReads.Load(),
		RedisErrors: s.RedisErrors.Load(),

		TotalErrors:     s.TotalErrors.Load(),
		CTPerrors:       s.CTPerrors.Load(),
		WebSocketErrors: s.WebSocketErrors.Load(),

		Uptime:    uptime.String(),
		StartTime: s.StartTime.Format(time.RFC3339),
	}
}

// Reset 重置所有统计（保留启动时间）
func (s *Statistics) Reset() {
	s.ActiveConnections.Store(0)
	s.TotalConnections.Store(0)
	s.FailedConnections.Store(0)

	s.ActiveWebSockets.Store(0)
	s.TotalWebSockets.Store(0)
	s.DisconnectedSockets.Store(0)

	s.TotalMessages.Store(0)
	s.MarketDataReceived.Store(0)
	s.MarketDataSent.Store(0)
	s.SubscribeRequests.Store(0)
	s.UnsubscribeRequests.Store(0)

	s.ActiveSubscriptions.Store(0)
	s.TotalSubscriptions.Store(0)
	s.FailedSubscriptions.Store(0)

	s.RedisWrites.Store(0)
	s.RedisReads.Store(0)
	s.RedisErrors.Store(0)

	s.TotalErrors.Store(0)
	s.CTPerrors.Store(0)
	s.WebSocketErrors.Store(0)
}

// 便捷的全局函数

// IncrementActiveConnections 增加活跃连接数（全局）
func IncrementActiveConnections() {
	Get().IncrementActiveConnections()
}

// DecrementActiveConnections 减少活跃连接数（全局）
func DecrementActiveConnections() {
	Get().DecrementActiveConnections()
}

// IncrementFailedConnections 增加失败连接数（全局）
func IncrementFailedConnections() {
	Get().IncrementFailedConnections()
}

// IncrementActiveWebSockets 增加活跃 WebSocket 连接数（全局）
func IncrementActiveWebSockets() {
	Get().IncrementActiveWebSockets()
}

// DecrementActiveWebSockets 减少活跃 WebSocket 连接数（全局）
func DecrementActiveWebSockets() {
	Get().DecrementActiveWebSockets()
}

// IncrementMarketDataReceived 增加接收的行情数据数（全局）
func IncrementMarketDataReceived() {
	Get().IncrementMarketDataReceived()
}

// IncrementMarketDataSent 增加发送的行情数据数（全局）
func IncrementMarketDataSent() {
	Get().IncrementMarketDataSent()
}

// IncrementSubscribeRequests 增加订阅请求数（全局）
func IncrementSubscribeRequests() {
	Get().IncrementSubscribeRequests()
}

// IncrementActiveSubscriptions 增加活跃订阅数（全局）
func IncrementActiveSubscriptions() {
	Get().IncrementActiveSubscriptions()
}

// DecrementActiveSubscriptions 减少活跃订阅数（全局）
func DecrementActiveSubscriptions() {
	Get().DecrementActiveSubscriptions()
}

// GetSnapshot 获取当前统计快照（全局）
func GetSnapshot() *Snapshot {
	return Get().GetSnapshot()
}
