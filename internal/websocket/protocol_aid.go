package websocket

import (
	"fmt"
	"strings"

	"github.com/pseudocodes/open-md-gateway-go/internal/market"
	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// handleAidProtocol 处理 aid 协议消息
func (s *Session) handleAidProtocol(aid string, msg map[string]interface{}) error {
	logger.Debug("Handling aid protocol",
		zap.String("session_id", s.id),
		zap.String("aid", aid))

	switch aid {
	case "subscribe_quote":
		return s.handleSubscribeQuote(msg)
	case "peek_message":
		return s.handlePeekMessage()
	default:
		// 未知的 aid 命令
		logger.Warn("Unknown aid command",
			zap.String("session_id", s.id),
			zap.String("aid", aid))
		stats.Get().IncrementWebSocketErrors()
		return fmt.Errorf("unknown aid command: %s", aid)
	}
}

// handleSubscribeQuote 处理订阅行情请求
// 支持逗号分隔的合约列表
func (s *Session) handleSubscribeQuote(msg map[string]interface{}) error {
	// 获取合约列表
	insList, ok := msg["ins_list"].(string)
	if !ok {
		return fmt.Errorf("missing or invalid 'ins_list' field")
	}

	if insList == "" {
		return fmt.Errorf("empty 'ins_list'")
	}

	logger.Info("Subscribe quote request",
		zap.String("session_id", s.id),
		zap.String("ins_list", insList))

	// 分割合约列表
	instruments := strings.Split(insList, ",")
	successCount := 0
	failedInstruments := make([]string, 0)

	for _, inst := range instruments {
		inst = strings.TrimSpace(inst)
		if inst == "" {
			continue
		}

		// 移除交易所前缀（如果存在）
		inst = removeExchangePrefix(inst)

		// 添加订阅
		if err := s.dispatcher.AddSubscription(s.id, inst); err != nil {
			logger.Error("Failed to subscribe instrument",
				zap.String("session_id", s.id),
				zap.String("instrument_id", inst),
				zap.Error(err))
			failedInstruments = append(failedInstruments, inst)
			continue
		}

		// 添加到会话订阅列表
		s.AddSubscription(inst)
		successCount++
		stats.IncrementSubscribeRequests()
		stats.IncrementActiveSubscriptions()

		logger.Debug("Instrument subscribed",
			zap.String("session_id", s.id),
			zap.String("instrument_id", inst))
	}

	// 发送响应
	response := map[string]interface{}{
		"aid":    "rtn_data",
		"status": "ok",
		"data": []interface{}{
			map[string]interface{}{
				"subscribed_count": successCount,
				"total_requested":  len(instruments),
			},
		},
	}

	if len(failedInstruments) > 0 {
		response["failed_instruments"] = failedInstruments
	}

	if err := s.sendJSON(response); err != nil {
		return fmt.Errorf("failed to send response: %w", err)
	}

	logger.Info("Subscribe quote completed",
		zap.String("session_id", s.id),
		zap.Int("success_count", successCount),
		zap.Int("failed_count", len(failedInstruments)))

	return nil
}

// handlePeekMessage 处理长轮询请求
// 实现 aid 协议的 peek_message 机制
func (s *Session) handlePeekMessage() error {
	logger.Debug("Peek message request",
		zap.String("session_id", s.id))

	// 设置挂起的 peek 标志
	s.SetPendingPeek(true)

	// 检查是否有缓存的行情数据
	if s.checkAndSendMarketData() {
		// 有数据发送，清除 pending 标志
		s.SetPendingPeek(false)
		return nil
	}

	// 没有新数据，保持 pending 状态
	// 当新的行情数据到达时，OnMarketData 会检查并发送
	logger.Debug("No cached market data, waiting for new data",
		zap.String("session_id", s.id))

	return nil
}

// OnMarketData 接收行情数据并检查是否有挂起的 peek_message
// 这个方法由服务器在接收到行情数据时调用
func (s *Session) OnMarketData(instrumentID string, data map[string]interface{}) {
	// 检查会话是否订阅了此合约
	if !s.HasSubscription(instrumentID) {
		return
	}

	logger.Debug("Market data received for session",
		zap.String("session_id", s.id),
		zap.String("instrument_id", instrumentID))

	// 缓存行情数据
	s.CacheMarketData(instrumentID, data)

	// 如果有挂起的 peek_message，立即发送数据
	if s.IsPendingPeek() {
		logger.Debug("Sending market data for pending peek",
			zap.String("session_id", s.id),
			zap.String("instrument_id", instrumentID))

		s.sendMarketDataWithDiff(instrumentID, data)
		s.SetPendingPeek(false)
	}
}

// sendMarketDataWithDiff 发送带差异的行情数据
// 计算与上次发送数据的差异，只发送更改的字段
func (s *Session) sendMarketDataWithDiff(instrumentID string, newData map[string]interface{}) {
	// 获取上次发送的数据
	oldData, exists := s.GetLastSentData(instrumentID)
	var oldDataMap map[string]interface{}
	if exists {
		oldDataMap, _ = oldData.(map[string]interface{})
	}

	// 计算差异
	diff := market.CalculateDiff(oldDataMap, newData)

	// 构建响应
	response := map[string]interface{}{
		"aid": "rtn_data",
		"data": []interface{}{
			map[string]interface{}{
				"quotes": map[string]interface{}{
					instrumentID: diff,
				},
			},
			map[string]interface{}{
				"account_id":      "",
				"ins_list":        "",
				"mdhis_more_data": false,
			},
		},
	}

	// 发送响应
	if err := s.sendJSON(response); err != nil {
		logger.Error("Failed to send market data",
			zap.String("session_id", s.id),
			zap.String("instrument_id", instrumentID),
			zap.Error(err))
		return
	}

	// 更新上次发送的数据
	s.SetLastSentData(instrumentID, newData)
	stats.IncrementMarketDataSent()

	logger.Debug("Market data sent with diff",
		zap.String("session_id", s.id),
		zap.String("instrument_id", instrumentID),
		zap.Int("diff_fields", len(diff)))
}

// checkAndSendMarketData 检查并发送缓存的行情数据
// 返回 true 如果有数据被发送
func (s *Session) checkAndSendMarketData() bool {
	s.cacheMu.RLock()
	hasCachedData := len(s.cachedMarketData) > 0
	s.cacheMu.RUnlock()

	if !hasCachedData {
		return false
	}

	// 收集所有缓存的数据
	s.cacheMu.Lock()
	cachedData := make(map[string]interface{})
	for inst, data := range s.cachedMarketData {
		cachedData[inst] = data
	}
	// 清除缓存
	s.cachedMarketData = make(map[string]interface{})
	s.cacheMu.Unlock()

	// 构建包含所有合约的响应
	quotes := make(map[string]interface{})
	for inst, data := range cachedData {
		dataMap, ok := data.(map[string]interface{})
		if !ok {
			continue
		}

		// 获取上次发送的数据
		oldData, exists := s.GetLastSentData(inst)
		var oldDataMap map[string]interface{}
		if exists {
			oldDataMap, _ = oldData.(map[string]interface{})
		}

		// 计算差异
		diff := market.CalculateDiff(oldDataMap, dataMap)
		quotes[inst] = diff

		// 更新上次发送的数据
		s.SetLastSentData(inst, dataMap)
	}

	if len(quotes) == 0 {
		return false
	}

	// 构建响应
	response := map[string]interface{}{
		"aid": "rtn_data",
		"data": []interface{}{
			map[string]interface{}{
				"quotes": quotes,
			},
			map[string]interface{}{
				"account_id":      "",
				"ins_list":        "",
				"mdhis_more_data": false,
			},
		},
	}

	// 发送响应
	if err := s.sendJSON(response); err != nil {
		logger.Error("Failed to send cached market data",
			zap.String("session_id", s.id),
			zap.Error(err))
		return false
	}

	stats.Get().MarketDataSent.Add(int64(len(quotes)))

	logger.Debug("Cached market data sent",
		zap.String("session_id", s.id),
		zap.Int("instrument_count", len(quotes)))

	return true
}

// removeExchangePrefix 移除交易所前缀
// 例如: "SHFE.rb2501" -> "rb2501"
func removeExchangePrefix(instrumentID string) string {
	// 检查是否包含点号
	if idx := strings.Index(instrumentID, "."); idx != -1 {
		// 返回点号后面的部分
		return instrumentID[idx+1:]
	}
	return instrumentID
}
