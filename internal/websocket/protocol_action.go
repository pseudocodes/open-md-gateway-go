package websocket

import (
	"fmt"
	"strings"

	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// handleActionProtocol 处理 action 协议消息
// action 协议是传统的兼容协议，支持主动推送
func (s *Session) handleActionProtocol(action string, msg map[string]interface{}) error {
	logger.Debug("Handling action protocol",
		zap.String("session_id", s.id),
		zap.String("action", action))

	switch action {
	case "subscribe":
		return s.handleSubscribe(msg)
	case "unsubscribe":
		return s.handleUnsubscribe(msg)
	case "list_instruments":
		return s.handleListInstruments()
	case "search_instruments":
		return s.handleSearchInstruments(msg)
	default:
		// 未知的 action 命令
		logger.Warn("Unknown action command",
			zap.String("session_id", s.id),
			zap.String("action", action))
		stats.Get().IncrementWebSocketErrors()
		return fmt.Errorf("unknown action command: %s", action)
	}
}

// handleSubscribe 处理订阅请求
func (s *Session) handleSubscribe(msg map[string]interface{}) error {
	// 获取合约 ID
	instrumentID, ok := msg["instrument_id"].(string)
	if !ok {
		// 尝试从 instruments 数组获取
		if instruments, ok := msg["instruments"].([]interface{}); ok && len(instruments) > 0 {
			// 处理多个合约
			return s.handleSubscribeMultiple(instruments)
		}
		return fmt.Errorf("missing or invalid 'instrument_id' field")
	}

	instrumentID = strings.TrimSpace(instrumentID)
	if instrumentID == "" {
		return fmt.Errorf("empty 'instrument_id'")
	}

	logger.Info("Subscribe request",
		zap.String("session_id", s.id),
		zap.String("instrument_id", instrumentID))

	// 移除交易所前缀
	instrumentID = removeExchangePrefix(instrumentID)

	// 添加订阅
	if err := s.dispatcher.AddSubscription(s.id, instrumentID); err != nil {
		logger.Error("Failed to subscribe instrument",
			zap.String("session_id", s.id),
			zap.String("instrument_id", instrumentID),
			zap.Error(err))

		// 发送错误响应
		response := map[string]interface{}{
			"action":        "subscribe_response",
			"instrument_id": instrumentID,
			"status":        "error",
			"error":         err.Error(),
		}
		return s.sendJSON(response)
	}

	// 添加到会话订阅列表
	s.AddSubscription(instrumentID)
	stats.IncrementSubscribeRequests()
	stats.IncrementActiveSubscriptions()

	// 发送成功响应
	response := map[string]interface{}{
		"action":        "subscribe_response",
		"instrument_id": instrumentID,
		"status":        "ok",
	}

	if err := s.sendJSON(response); err != nil {
		return fmt.Errorf("failed to send response: %w", err)
	}

	logger.Info("Subscribe completed",
		zap.String("session_id", s.id),
		zap.String("instrument_id", instrumentID))

	return nil
}

// handleSubscribeMultiple 处理多个合约订阅
func (s *Session) handleSubscribeMultiple(instruments []interface{}) error {
	successCount := 0
	failedInstruments := make([]string, 0)

	for _, inst := range instruments {
		instrumentID, ok := inst.(string)
		if !ok {
			continue
		}

		instrumentID = strings.TrimSpace(instrumentID)
		if instrumentID == "" {
			continue
		}

		// 移除交易所前缀
		instrumentID = removeExchangePrefix(instrumentID)

		// 添加订阅
		if err := s.dispatcher.AddSubscription(s.id, instrumentID); err != nil {
			logger.Error("Failed to subscribe instrument",
				zap.String("session_id", s.id),
				zap.String("instrument_id", instrumentID),
				zap.Error(err))
			failedInstruments = append(failedInstruments, instrumentID)
			continue
		}

		// 添加到会话订阅列表
		s.AddSubscription(instrumentID)
		successCount++
		stats.IncrementSubscribeRequests()
		stats.IncrementActiveSubscriptions()
	}

	// 发送响应
	response := map[string]interface{}{
		"action":           "subscribe_response",
		"status":           "ok",
		"subscribed_count": successCount,
		"total_requested":  len(instruments),
	}

	if len(failedInstruments) > 0 {
		response["failed_instruments"] = failedInstruments
	}

	if err := s.sendJSON(response); err != nil {
		return fmt.Errorf("failed to send response: %w", err)
	}

	logger.Info("Multiple subscribe completed",
		zap.String("session_id", s.id),
		zap.Int("success_count", successCount),
		zap.Int("failed_count", len(failedInstruments)))

	return nil
}

// handleUnsubscribe 处理取消订阅请求
func (s *Session) handleUnsubscribe(msg map[string]interface{}) error {
	// 获取合约 ID
	instrumentID, ok := msg["instrument_id"].(string)
	if !ok {
		// 尝试从 instruments 数组获取
		if instruments, ok := msg["instruments"].([]interface{}); ok && len(instruments) > 0 {
			// 处理多个合约
			return s.handleUnsubscribeMultiple(instruments)
		}
		return fmt.Errorf("missing or invalid 'instrument_id' field")
	}

	instrumentID = strings.TrimSpace(instrumentID)
	if instrumentID == "" {
		return fmt.Errorf("empty 'instrument_id'")
	}

	logger.Info("Unsubscribe request",
		zap.String("session_id", s.id),
		zap.String("instrument_id", instrumentID))

	// 移除交易所前缀
	instrumentID = removeExchangePrefix(instrumentID)

	// 移除订阅
	if err := s.dispatcher.RemoveSubscription(s.id, instrumentID); err != nil {
		logger.Error("Failed to unsubscribe instrument",
			zap.String("session_id", s.id),
			zap.String("instrument_id", instrumentID),
			zap.Error(err))

		// 发送错误响应
		response := map[string]interface{}{
			"action":        "unsubscribe_response",
			"instrument_id": instrumentID,
			"status":        "error",
			"error":         err.Error(),
		}
		return s.sendJSON(response)
	}

	// 从会话订阅列表移除
	s.RemoveSubscription(instrumentID)
	stats.Get().IncrementUnsubscribeRequests()
	stats.DecrementActiveSubscriptions()

	// 发送成功响应
	response := map[string]interface{}{
		"action":        "unsubscribe_response",
		"instrument_id": instrumentID,
		"status":        "ok",
	}

	if err := s.sendJSON(response); err != nil {
		return fmt.Errorf("failed to send response: %w", err)
	}

	logger.Info("Unsubscribe completed",
		zap.String("session_id", s.id),
		zap.String("instrument_id", instrumentID))

	return nil
}

// handleUnsubscribeMultiple 处理多个合约取消订阅
func (s *Session) handleUnsubscribeMultiple(instruments []interface{}) error {
	successCount := 0
	failedInstruments := make([]string, 0)

	for _, inst := range instruments {
		instrumentID, ok := inst.(string)
		if !ok {
			continue
		}

		instrumentID = strings.TrimSpace(instrumentID)
		if instrumentID == "" {
			continue
		}

		// 移除交易所前缀
		instrumentID = removeExchangePrefix(instrumentID)

		// 移除订阅
		if err := s.dispatcher.RemoveSubscription(s.id, instrumentID); err != nil {
			logger.Error("Failed to unsubscribe instrument",
				zap.String("session_id", s.id),
				zap.String("instrument_id", instrumentID),
				zap.Error(err))
			failedInstruments = append(failedInstruments, instrumentID)
			continue
		}

		// 从会话订阅列表移除
		s.RemoveSubscription(instrumentID)
		successCount++
		stats.Get().IncrementUnsubscribeRequests()
		stats.DecrementActiveSubscriptions()
	}

	// 发送响应
	response := map[string]interface{}{
		"action":             "unsubscribe_response",
		"status":             "ok",
		"unsubscribed_count": successCount,
		"total_requested":    len(instruments),
	}

	if len(failedInstruments) > 0 {
		response["failed_instruments"] = failedInstruments
	}

	if err := s.sendJSON(response); err != nil {
		return fmt.Errorf("failed to send response: %w", err)
	}

	logger.Info("Multiple unsubscribe completed",
		zap.String("session_id", s.id),
		zap.Int("success_count", successCount),
		zap.Int("failed_count", len(failedInstruments)))

	return nil
}

// handleListInstruments 返回所有已订阅合约列表
func (s *Session) handleListInstruments() error {
	logger.Debug("List instruments request",
		zap.String("session_id", s.id))

	// 获取会话的所有订阅
	instruments := s.GetSubscriptions()

	// 发送响应
	response := map[string]interface{}{
		"action":      "list_instruments_response",
		"status":      "ok",
		"instruments": instruments,
		"count":       len(instruments),
	}

	if err := s.sendJSON(response); err != nil {
		return fmt.Errorf("failed to send response: %w", err)
	}

	logger.Debug("List instruments completed",
		zap.String("session_id", s.id),
		zap.Int("count", len(instruments)))

	return nil
}

// handleSearchInstruments 搜索合约
func (s *Session) handleSearchInstruments(msg map[string]interface{}) error {
	// 获取搜索关键字
	keyword, ok := msg["keyword"].(string)
	if !ok {
		return fmt.Errorf("missing or invalid 'keyword' field")
	}

	keyword = strings.TrimSpace(keyword)
	if keyword == "" {
		return fmt.Errorf("empty 'keyword'")
	}

	logger.Debug("Search instruments request",
		zap.String("session_id", s.id),
		zap.String("keyword", keyword))

	// 获取会话的所有订阅
	allInstruments := s.GetSubscriptions()

	// 搜索匹配的合约
	matchedInstruments := make([]string, 0)
	keyword = strings.ToLower(keyword)

	for _, inst := range allInstruments {
		if strings.Contains(strings.ToLower(inst), keyword) {
			matchedInstruments = append(matchedInstruments, inst)
		}
	}

	// 发送响应
	response := map[string]interface{}{
		"action":      "search_instruments_response",
		"status":      "ok",
		"keyword":     keyword,
		"instruments": matchedInstruments,
		"count":       len(matchedInstruments),
	}

	if err := s.sendJSON(response); err != nil {
		return fmt.Errorf("failed to send response: %w", err)
	}

	logger.Debug("Search instruments completed",
		zap.String("session_id", s.id),
		zap.String("keyword", keyword),
		zap.Int("matched_count", len(matchedInstruments)))

	return nil
}

// OnMarketDataAction 接收行情数据并主动推送（action 协议）
// 这个方法由服务器在接收到行情数据时调用
func (s *Session) OnMarketDataAction(instrumentID string, data map[string]interface{}) {
	// 检查会话是否订阅了此合约
	if !s.HasSubscription(instrumentID) {
		return
	}

	logger.Debug("Pushing market data (action protocol)",
		zap.String("session_id", s.id),
		zap.String("instrument_id", instrumentID))

	// 构建响应（主动推送）
	response := map[string]interface{}{
		"action":        "market_data",
		"instrument_id": instrumentID,
		"data":          data,
	}

	// 发送响应
	if err := s.sendJSON(response); err != nil {
		logger.Error("Failed to push market data",
			zap.String("session_id", s.id),
			zap.String("instrument_id", instrumentID),
			zap.Error(err))
		return
	}

	stats.IncrementMarketDataSent()

	logger.Debug("Market data pushed (action protocol)",
		zap.String("session_id", s.id),
		zap.String("instrument_id", instrumentID))
}
