package ctp

import (
	"time"
)

// EventType 定义 CTP 事件类型
type EventType int

const (
	EventFrontConnected EventType = iota
	EventFrontDisconnected
	EventUserLogin
	EventMarketData
	EventSubscribeResponse
	EventUnsubscribeResponse
	EventError
)

// String 返回事件类型的字符串表示
func (e EventType) String() string {
	switch e {
	case EventFrontConnected:
		return "FrontConnected"
	case EventFrontDisconnected:
		return "FrontDisconnected"
	case EventUserLogin:
		return "UserLogin"
	case EventMarketData:
		return "MarketData"
	case EventSubscribeResponse:
		return "SubscribeResponse"
	case EventUnsubscribeResponse:
		return "UnsubscribeResponse"
	case EventError:
		return "Error"
	default:
		return "Unknown"
	}
}

// Event 表示一个 CTP 事件
type Event struct {
	Type         EventType
	ConnectionID string
	Data         interface{}
	Error        error
	Timestamp    time.Time
}

// FrontConnectedEvent 前置机连接成功事件
type FrontConnectedEvent struct {
	ConnectionID string
}

// FrontDisconnectedEvent 前置机断开连接事件
type FrontDisconnectedEvent struct {
	ConnectionID string
	Reason       int
}

// UserLoginEvent 用户登录事件
type UserLoginEvent struct {
	ConnectionID string
	Success      bool
	ErrorID      int
	ErrorMsg     string
}

// MarketDataEvent 行情数据事件
type MarketDataEvent struct {
	ConnectionID string
	InstrumentID string
	Data         map[string]interface{}
}

// SubscribeResponseEvent 订阅响应事件
type SubscribeResponseEvent struct {
	ConnectionID string
	InstrumentID string
	Success      bool
	ErrorID      int
	ErrorMsg     string
}

// UnsubscribeResponseEvent 取消订阅响应事件
type UnsubscribeResponseEvent struct {
	ConnectionID string
	InstrumentID string
	Success      bool
	ErrorID      int
	ErrorMsg     string
}

// ErrorEvent 错误事件
type ErrorEvent struct {
	ConnectionID string
	ErrorID      int
	ErrorMsg     string
}

// NewFrontConnectedEvent 创建前置机连接成功事件
func NewFrontConnectedEvent(connID string) Event {
	return Event{
		Type:         EventFrontConnected,
		ConnectionID: connID,
		Data: FrontConnectedEvent{
			ConnectionID: connID,
		},
		Timestamp: time.Now(),
	}
}

// NewFrontDisconnectedEvent 创建前置机断开连接事件
func NewFrontDisconnectedEvent(connID string, reason int) Event {
	return Event{
		Type:         EventFrontDisconnected,
		ConnectionID: connID,
		Data: FrontDisconnectedEvent{
			ConnectionID: connID,
			Reason:       reason,
		},
		Timestamp: time.Now(),
	}
}

// NewUserLoginEvent 创建用户登录事件
func NewUserLoginEvent(connID string, success bool, errorID int, errorMsg string) Event {
	return Event{
		Type:         EventUserLogin,
		ConnectionID: connID,
		Data: UserLoginEvent{
			ConnectionID: connID,
			Success:      success,
			ErrorID:      errorID,
			ErrorMsg:     errorMsg,
		},
		Timestamp: time.Now(),
	}
}

// NewMarketDataEvent 创建行情数据事件
func NewMarketDataEvent(connID, instrumentID string, data map[string]interface{}) Event {
	return Event{
		Type:         EventMarketData,
		ConnectionID: connID,
		Data: MarketDataEvent{
			ConnectionID: connID,
			InstrumentID: instrumentID,
			Data:         data,
		},
		Timestamp: time.Now(),
	}
}

// NewSubscribeResponseEvent 创建订阅响应事件
func NewSubscribeResponseEvent(connID, instrumentID string, success bool, errorID int, errorMsg string) Event {
	return Event{
		Type:         EventSubscribeResponse,
		ConnectionID: connID,
		Data: SubscribeResponseEvent{
			ConnectionID: connID,
			InstrumentID: instrumentID,
			Success:      success,
			ErrorID:      errorID,
			ErrorMsg:     errorMsg,
		},
		Timestamp: time.Now(),
	}
}

// NewUnsubscribeResponseEvent 创建取消订阅响应事件
func NewUnsubscribeResponseEvent(connID, instrumentID string, success bool, errorID int, errorMsg string) Event {
	return Event{
		Type:         EventUnsubscribeResponse,
		ConnectionID: connID,
		Data: UnsubscribeResponseEvent{
			ConnectionID: connID,
			InstrumentID: instrumentID,
			Success:      success,
			ErrorID:      errorID,
			ErrorMsg:     errorMsg,
		},
		Timestamp: time.Now(),
	}
}

// NewErrorEvent 创建错误事件
func NewErrorEvent(connID string, errorID int, errorMsg string) Event {
	return Event{
		Type:         EventError,
		ConnectionID: connID,
		Data: ErrorEvent{
			ConnectionID: connID,
			ErrorID:      errorID,
			ErrorMsg:     errorMsg,
		},
		Error:     nil,
		Timestamp: time.Now(),
	}
}
