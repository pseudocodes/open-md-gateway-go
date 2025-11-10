package dispatcher

import (
	"time"
)

// SubscriptionStatus 订阅状态
type SubscriptionStatus int

const (
	// StatusPending 订阅请求已创建，等待处理
	StatusPending SubscriptionStatus = iota
	// StatusSubscribing 正在向 CTP 发送订阅请求
	StatusSubscribing
	// StatusActive 订阅已激活，正在接收行情数据
	StatusActive
	// StatusFailed 订阅失败
	StatusFailed
	// StatusCancelled 订阅已取消
	StatusCancelled
)

// String 返回订阅状态的字符串表示
func (s SubscriptionStatus) String() string {
	switch s {
	case StatusPending:
		return "Pending"
	case StatusSubscribing:
		return "Subscribing"
	case StatusActive:
		return "Active"
	case StatusFailed:
		return "Failed"
	case StatusCancelled:
		return "Cancelled"
	default:
		return "Unknown"
	}
}

// SubscriptionInfo 订阅信息
type SubscriptionInfo struct {
	// InstrumentID 合约 ID
	InstrumentID string

	// AssignedConnectionID 分配的连接 ID
	AssignedConnectionID string

	// Status 订阅状态
	Status SubscriptionStatus

	// RequestingSessions 请求此订阅的会话 ID 列表
	RequestingSessions []string

	// CreatedAt 创建时间
	CreatedAt time.Time

	// LastUpdate 最后更新时间
	LastUpdate time.Time

	// RetryCount 重试次数
	RetryCount int

	// ErrorMsg 错误消息（如果失败）
	ErrorMsg string
}

// NewSubscriptionInfo 创建新的订阅信息
func NewSubscriptionInfo(instrumentID, connectionID, sessionID string) *SubscriptionInfo {
	now := time.Now()
	return &SubscriptionInfo{
		InstrumentID:         instrumentID,
		AssignedConnectionID: connectionID,
		Status:               StatusPending,
		RequestingSessions:   []string{sessionID},
		CreatedAt:            now,
		LastUpdate:           now,
		RetryCount:           0,
		ErrorMsg:             "",
	}
}

// AddSession 添加请求会话
func (s *SubscriptionInfo) AddSession(sessionID string) {
	// 检查会话是否已存在
	for _, sid := range s.RequestingSessions {
		if sid == sessionID {
			return
		}
	}

	s.RequestingSessions = append(s.RequestingSessions, sessionID)
	s.LastUpdate = time.Now()
}

// RemoveSession 移除请求会话
func (s *SubscriptionInfo) RemoveSession(sessionID string) bool {
	for i, sid := range s.RequestingSessions {
		if sid == sessionID {
			// 移除会话
			s.RequestingSessions = append(s.RequestingSessions[:i], s.RequestingSessions[i+1:]...)
			s.LastUpdate = time.Now()
			return true
		}
	}
	return false
}

// HasSession 检查是否包含指定会话
func (s *SubscriptionInfo) HasSession(sessionID string) bool {
	for _, sid := range s.RequestingSessions {
		if sid == sessionID {
			return true
		}
	}
	return false
}

// SessionCount 返回请求会话数量
func (s *SubscriptionInfo) SessionCount() int {
	return len(s.RequestingSessions)
}

// UpdateStatus 更新订阅状态
func (s *SubscriptionInfo) UpdateStatus(status SubscriptionStatus) {
	s.Status = status
	s.LastUpdate = time.Now()
}

// UpdateStatusWithError 更新订阅状态并设置错误消息
func (s *SubscriptionInfo) UpdateStatusWithError(status SubscriptionStatus, errorMsg string) {
	s.Status = status
	s.ErrorMsg = errorMsg
	s.LastUpdate = time.Now()
}

// IncrementRetry 增加重试次数
func (s *SubscriptionInfo) IncrementRetry() {
	s.RetryCount++
	s.LastUpdate = time.Now()
}

// ResetRetry 重置重试次数
func (s *SubscriptionInfo) ResetRetry() {
	s.RetryCount = 0
	s.LastUpdate = time.Now()
}

// IsActive 检查订阅是否处于活动状态
func (s *SubscriptionInfo) IsActive() bool {
	return s.Status == StatusActive
}

// IsFailed 检查订阅是否失败
func (s *SubscriptionInfo) IsFailed() bool {
	return s.Status == StatusFailed
}

// IsCancelled 检查订阅是否已取消
func (s *SubscriptionInfo) IsCancelled() bool {
	return s.Status == StatusCancelled
}

// CanRetry 检查是否可以重试（基于重试次数）
func (s *SubscriptionInfo) CanRetry(maxRetries int) bool {
	return s.RetryCount < maxRetries
}

// Clone 创建订阅信息的副本
func (s *SubscriptionInfo) Clone() *SubscriptionInfo {
	sessions := make([]string, len(s.RequestingSessions))
	copy(sessions, s.RequestingSessions)

	return &SubscriptionInfo{
		InstrumentID:         s.InstrumentID,
		AssignedConnectionID: s.AssignedConnectionID,
		Status:               s.Status,
		RequestingSessions:   sessions,
		CreatedAt:            s.CreatedAt,
		LastUpdate:           s.LastUpdate,
		RetryCount:           s.RetryCount,
		ErrorMsg:             s.ErrorMsg,
	}
}
