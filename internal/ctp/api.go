package ctp

import (
	"fmt"
	"sync"
	"time"

	"github.com/pseudocodes/go2ctp/ctp"
	"github.com/pseudocodes/go2ctp/thost"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// MdAPI 封装 thost.MdApi，提供行情 API 接口
type MdAPI struct {
	api       thost.MdApi
	spi       *MdSpi
	connID    string
	flowPath  string
	frontAddr string

	// 用于事件通知的通道
	eventChan chan Event

	// 状态管理
	isConnected bool
	isLoggedIn  bool
	mu          sync.RWMutex

	// 停止信号
	stopChan chan struct{}
}

// MdSpi 实现 thost.MdSpi 接口，处理 CTP 回调
type MdSpi struct {
	api       *MdAPI
	eventChan chan Event
}

// NewMdAPI 创建新的行情 API 实例
func NewMdAPI(connID, flowPath, frontAddr string) (*MdAPI, error) {
	if connID == "" {
		return nil, fmt.Errorf("connection ID cannot be empty")
	}
	if frontAddr == "" {
		return nil, fmt.Errorf("front address cannot be empty")
	}

	api := &MdAPI{
		connID:    connID,
		flowPath:  flowPath,
		frontAddr: frontAddr,
		eventChan: make(chan Event, 1000),
		stopChan:  make(chan struct{}),
	}

	// 创建 CTP API 实例
	mdapi := ctp.CreateMdApi(
		ctp.MdFlowPath(flowPath),
		ctp.MdUsingUDP(false),
		ctp.MdMultiCast(false),
	)

	api.api = mdapi

	// 创建并注册 SPI
	api.spi = &MdSpi{
		api:       api,
		eventChan: api.eventChan,
	}
	api.api.RegisterSpi(api.spi)

	// 注册前置机地址
	api.api.RegisterFront(frontAddr)

	logger.Info("MdAPI created",
		zap.String("connection_id", connID),
		zap.String("front_addr", frontAddr),
		zap.String("flow_path", flowPath))

	return api, nil
}

// Connect 连接到 CTP 前置机
func (m *MdAPI) Connect() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.isConnected {
		return fmt.Errorf("already connected")
	}

	logger.Info("Connecting to CTP front",
		zap.String("connection_id", m.connID),
		zap.String("front_addr", m.frontAddr))

	// 初始化连接（使用安全调用）
	if err := safeGoCTPCall(func() {
		m.api.Init()
	}); err != nil {
		return fmt.Errorf("failed to initialize CTP API: %w", err)
	}

	return nil
}

// Login 登录到 CTP 系统（行情 API 不需要用户名密码）
func (m *MdAPI) Login() error {
	m.mu.RLock()
	if !m.isConnected {
		m.mu.RUnlock()
		return fmt.Errorf("not connected")
	}
	if m.isLoggedIn {
		m.mu.RUnlock()
		return fmt.Errorf("already logged in")
	}
	m.mu.RUnlock()

	logger.Info("Logging in to CTP",
		zap.String("connection_id", m.connID))

	// 行情 API 登录不需要用户名密码
	req := &thost.CThostFtdcReqUserLoginField{}
	requestID := int(time.Now().UnixNano() % 1000000)

	// 使用安全调用
	ret, err := safeGoCTPCallWithReturn(func() int {
		return m.api.ReqUserLogin(req, requestID)
	})
	if err != nil {
		return fmt.Errorf("login request panic: %w", err)
	}
	if ret != 0 {
		return fmt.Errorf("login request failed with code: %d", ret)
	}

	return nil
}

// SubscribeMarketData 订阅行情数据
func (m *MdAPI) SubscribeMarketData(instruments []string) error {
	m.mu.RLock()
	if !m.isLoggedIn {
		m.mu.RUnlock()
		return fmt.Errorf("not logged in")
	}
	m.mu.RUnlock()

	if len(instruments) == 0 {
		return fmt.Errorf("no instruments to subscribe")
	}

	logger.Debug("Subscribing to market data",
		zap.String("connection_id", m.connID),
		zap.Strings("instruments", instruments))

	// 使用安全调用
	ret, err := safeGoCTPCallWithReturn(func() int {
		return m.api.SubscribeMarketData(instruments...)
	})
	if err != nil {
		return fmt.Errorf("subscribe request panic: %w", err)
	}
	if ret != 0 {
		return fmt.Errorf("subscribe request failed with code: %d", ret)
	}

	return nil
}

// UnsubscribeMarketData 取消订阅行情数据
func (m *MdAPI) UnsubscribeMarketData(instruments []string) error {
	m.mu.RLock()
	if !m.isLoggedIn {
		m.mu.RUnlock()
		return fmt.Errorf("not logged in")
	}
	m.mu.RUnlock()

	if len(instruments) == 0 {
		return fmt.Errorf("no instruments to unsubscribe")
	}

	logger.Debug("Unsubscribing from market data",
		zap.String("connection_id", m.connID),
		zap.Strings("instruments", instruments))

	// 使用安全调用
	ret, err := safeGoCTPCallWithReturn(func() int {
		return m.api.UnSubscribeMarketData(instruments...)
	})
	if err != nil {
		return fmt.Errorf("unsubscribe request panic: %w", err)
	}
	if ret != 0 {
		return fmt.Errorf("unsubscribe request failed with code: %d", ret)
	}

	return nil
}

// GetEventChan 返回事件通道
func (m *MdAPI) GetEventChan() <-chan Event {
	return m.eventChan
}

// IsConnected 返回连接状态
func (m *MdAPI) IsConnected() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.isConnected
}

// IsLoggedIn 返回登录状态
func (m *MdAPI) IsLoggedIn() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.isLoggedIn
}

// Release 释放 API 资源
func (m *MdAPI) Release() {
	m.mu.Lock()
	defer m.mu.Unlock()

	logger.Info("Releasing MdAPI",
		zap.String("connection_id", m.connID))

	close(m.stopChan)

	if m.api != nil {
		// 使用安全调用释放资源
		if err := safeGoCTPCall(func() {
			m.api.Release()
		}); err != nil {
			logger.Error("Error releasing CTP API",
				zap.String("connection_id", m.connID),
				zap.Error(err))
		}
		m.api = nil
	}

	m.isConnected = false
	m.isLoggedIn = false
}

// ============================================================================
// MdSpi 回调实现
// ============================================================================

// OnFrontConnected 当客户端与交易后台建立起通信连接时（还未登录前），该方法被调用
func (s *MdSpi) OnFrontConnected() {
	logger.Info("Front connected",
		zap.String("connection_id", s.api.connID))

	s.api.mu.Lock()
	s.api.isConnected = true
	s.api.mu.Unlock()

	// 发送连接成功事件
	s.eventChan <- NewFrontConnectedEvent(s.api.connID)

	// 自动登录
	go func() {
		time.Sleep(100 * time.Millisecond)
		if err := s.api.Login(); err != nil {
			logger.Error("Auto login failed",
				zap.String("connection_id", s.api.connID),
				zap.Error(err))
		}
	}()
}

// OnFrontDisconnected 当客户端与交易后台通信连接断开时，该方法被调用
func (s *MdSpi) OnFrontDisconnected(nReason int) {
	logger.Warn("Front disconnected",
		zap.String("connection_id", s.api.connID),
		zap.Int("reason", nReason))

	s.api.mu.Lock()
	s.api.isConnected = false
	s.api.isLoggedIn = false
	s.api.mu.Unlock()

	// 发送断开连接事件
	s.eventChan <- NewFrontDisconnectedEvent(s.api.connID, nReason)
}

// OnHeartBeatWarning 心跳超时警告
func (s *MdSpi) OnHeartBeatWarning(nTimeLapse int) {
	logger.Warn("Heartbeat warning",
		zap.String("connection_id", s.api.connID),
		zap.Int("time_lapse", nTimeLapse))
}

// OnRspUserLogin 登录请求响应
func (s *MdSpi) OnRspUserLogin(pRspUserLogin *thost.CThostFtdcRspUserLoginField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {

	success := pRspInfo == nil || pRspInfo.ErrorID == 0
	errorID := 0
	errorMsg := ""

	if pRspInfo != nil && pRspInfo.ErrorID != 0 {
		errorID = int(pRspInfo.ErrorID)
		errorMsg = string(pRspInfo.ErrorMsg[:])
		logger.Error("Login failed",
			zap.String("connection_id", s.api.connID),
			zap.Int("error_id", errorID),
			zap.String("error_msg", errorMsg))
	} else {
		logger.Info("Login successful",
			zap.String("connection_id", s.api.connID))

		s.api.mu.Lock()
		s.api.isLoggedIn = true
		s.api.mu.Unlock()
	}

	// 发送登录事件
	s.eventChan <- NewUserLoginEvent(s.api.connID, success, errorID, errorMsg)
}

// OnRspUserLogout 登出请求响应
func (s *MdSpi) OnRspUserLogout(pUserLogout *thost.CThostFtdcUserLogoutField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {
	logger.Info("User logged out",
		zap.String("connection_id", s.api.connID))
}

// OnRspQryMulticastInstrument 请求查询组播合约响应
func (s *MdSpi) OnRspQryMulticastInstrument(pMulticastInstrument *thost.CThostFtdcMulticastInstrumentField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {
	// 不需要处理
}

// OnRtnDepthMarketData 深度行情通知
func (s *MdSpi) OnRtnDepthMarketData(pDepthMarketData *thost.CThostFtdcDepthMarketDataField) {
	if pDepthMarketData == nil {
		return
	}

	// 转换行情数据为 map
	data := convertCTPMarketData(pDepthMarketData)

	instrumentID := pDepthMarketData.InstrumentID.String()

	logger.Debug("Market data received",
		zap.String("connection_id", s.api.connID),
		zap.String("instrument_id", instrumentID))

	// 发送行情数据事件
	s.eventChan <- NewMarketDataEvent(s.api.connID, instrumentID, data)
}

// OnRspSubMarketData 订阅行情应答
func (s *MdSpi) OnRspSubMarketData(pSpecificInstrument *thost.CThostFtdcSpecificInstrumentField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {

	if pSpecificInstrument == nil {
		return
	}

	instrumentID := string(pSpecificInstrument.InstrumentID[:])
	success := pRspInfo == nil || pRspInfo.ErrorID == 0
	errorID := 0
	errorMsg := ""

	if pRspInfo != nil && pRspInfo.ErrorID != 0 {
		errorID = int(pRspInfo.ErrorID)
		errorMsg = string(pRspInfo.ErrorMsg[:])
		logger.Warn("Subscribe failed",
			zap.String("connection_id", s.api.connID),
			zap.String("instrument_id", instrumentID),
			zap.Int("error_id", errorID),
			zap.String("error_msg", errorMsg))
	} else {
		logger.Debug("Subscribe successful",
			zap.String("connection_id", s.api.connID),
			zap.String("instrument_id", instrumentID))
	}

	// 发送订阅响应事件
	s.eventChan <- NewSubscribeResponseEvent(s.api.connID, instrumentID, success, errorID, errorMsg)
}

// OnRspUnSubMarketData 取消订阅行情应答
func (s *MdSpi) OnRspUnSubMarketData(pSpecificInstrument *thost.CThostFtdcSpecificInstrumentField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {

	if pSpecificInstrument == nil {
		return
	}

	instrumentID := string(pSpecificInstrument.InstrumentID[:])
	success := pRspInfo == nil || pRspInfo.ErrorID == 0
	errorID := 0
	errorMsg := ""

	if pRspInfo != nil && pRspInfo.ErrorID != 0 {
		errorID = int(pRspInfo.ErrorID)
		errorMsg = string(pRspInfo.ErrorMsg[:])
		logger.Warn("Unsubscribe failed",
			zap.String("connection_id", s.api.connID),
			zap.String("instrument_id", instrumentID),
			zap.Int("error_id", errorID),
			zap.String("error_msg", errorMsg))
	} else {
		logger.Debug("Unsubscribe successful",
			zap.String("connection_id", s.api.connID),
			zap.String("instrument_id", instrumentID))
	}

	// 发送取消订阅响应事件
	s.eventChan <- NewUnsubscribeResponseEvent(s.api.connID, instrumentID, success, errorID, errorMsg)
}

// OnRspSubForQuoteRsp 订阅询价应答
func (s *MdSpi) OnRspSubForQuoteRsp(pSpecificInstrument *thost.CThostFtdcSpecificInstrumentField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {
	// 不需要处理
}

// OnRspUnSubForQuoteRsp 取消订阅询价应答
func (s *MdSpi) OnRspUnSubForQuoteRsp(pSpecificInstrument *thost.CThostFtdcSpecificInstrumentField,
	pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {
	// 不需要处理
}

// OnRtnForQuoteRsp 询价通知
func (s *MdSpi) OnRtnForQuoteRsp(pForQuoteRsp *thost.CThostFtdcForQuoteRspField) {
	// 不需要处理
}

// OnRspError 错误应答
func (s *MdSpi) OnRspError(pRspInfo *thost.CThostFtdcRspInfoField, nRequestID int, bIsLast bool) {
	if pRspInfo == nil {
		return
	}

	errorID := int(pRspInfo.ErrorID)
	errorMsg := string(pRspInfo.ErrorMsg[:])

	logger.Error("CTP error",
		zap.String("connection_id", s.api.connID),
		zap.Int("error_id", errorID),
		zap.String("error_msg", errorMsg))

	// 发送错误事件
	s.eventChan <- NewErrorEvent(s.api.connID, errorID, errorMsg)
}

// ============================================================================
// 辅助函数
// ============================================================================

// convertCTPMarketData 将 CTP 行情数据转换为 map
func convertCTPMarketData(data *thost.CThostFtdcDepthMarketDataField) map[string]interface{} {
	result := make(map[string]interface{})

	result["instrument_id"] = data.InstrumentID.String()
	result["trading_day"] = data.TradingDay.String()
	result["update_time"] = data.UpdateTime.String()
	result["update_millisec"] = int(data.UpdateMillisec)
	result["last_price"] = float64(data.LastPrice)
	result["pre_settlement_price"] = float64(data.PreSettlementPrice)
	result["pre_close_price"] = float64(data.PreClosePrice)
	result["pre_open_interest"] = float64(data.PreOpenInterest)
	result["open_price"] = float64(data.OpenPrice)
	result["highest_price"] = float64(data.HighestPrice)
	result["lowest_price"] = float64(data.LowestPrice)
	result["volume"] = int(data.Volume)
	result["turnover"] = float64(data.Turnover)
	result["open_interest"] = float64(data.OpenInterest)
	result["close_price"] = float64(data.ClosePrice)
	result["settlement_price"] = float64(data.SettlementPrice)
	result["upper_limit_price"] = float64(data.UpperLimitPrice)
	result["lower_limit_price"] = float64(data.LowerLimitPrice)
	result["bid_price1"] = float64(data.BidPrice1)
	result["bid_volume1"] = int(data.BidVolume1)
	result["ask_price1"] = float64(data.AskPrice1)
	result["ask_volume1"] = int(data.AskVolume1)
	result["average_price"] = float64(data.AveragePrice)
	result["action_day"] = data.ActionDay.String()

	// 计算时间戳（毫秒）
	timestamp := calculateTimestamp(
		data.TradingDay.String(),
		data.UpdateTime.String(),
		int(data.UpdateMillisec),
	)
	result["timestamp"] = timestamp

	// 格式化日期时间
	datetime := formatDatetime(
		data.TradingDay.String(),
		data.UpdateTime.String(),
		int(data.UpdateMillisec),
	)
	result["datetime"] = datetime

	return result
}

// calculateTimestamp 计算时间戳（毫秒）
func calculateTimestamp(tradingDay, updateTime string, updateMillisec int) int64 {
	// 解析交易日和更新时间
	// 格式: tradingDay="20240101", updateTime="09:30:00"
	layout := "20060102 15:04:05"
	timeStr := tradingDay + " " + updateTime

	t, err := time.Parse(layout, timeStr)
	if err != nil {
		logger.Error("Failed to parse time",
			zap.String("trading_day", tradingDay),
			zap.String("update_time", updateTime),
			zap.Error(err))
		return time.Now().UnixMilli()
	}

	// 添加毫秒
	t = t.Add(time.Duration(updateMillisec) * time.Millisecond)

	return t.UnixMilli()
}

// formatDatetime 格式化日期时间
func formatDatetime(tradingDay, updateTime string, updateMillisec int) string {
	// 格式: "2024-01-01 09:30:00.000"
	layout := "20060102 15:04:05"
	timeStr := tradingDay + " " + updateTime

	t, err := time.Parse(layout, timeStr)
	if err != nil {
		logger.Error("Failed to parse time",
			zap.String("trading_day", tradingDay),
			zap.String("update_time", updateTime),
			zap.Error(err))
		return time.Now().Format("2006-01-02 15:04:05.000")
	}

	// 添加毫秒
	t = t.Add(time.Duration(updateMillisec) * time.Millisecond)

	return t.Format("2006-01-02 15:04:05.000")
}
