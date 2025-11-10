package market

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/pseudocodes/go2ctp/thost"
)

// ConvertCTPToJSON 将 CTP 行情数据转换为 JSON map
func ConvertCTPToJSON(ctpData *thost.CThostFtdcDepthMarketDataField) (map[string]interface{}, error) {
	if ctpData == nil {
		return nil, fmt.Errorf("ctpData is nil")
	}

	// 转换为结构化数据
	data := &DepthMarketData{
		InstrumentID:       strings.TrimSpace(ctpData.InstrumentID.String()),
		TradingDay:         strings.TrimSpace(ctpData.TradingDay.String()),
		ActionDay:          strings.TrimSpace(ctpData.ActionDay.String()),
		UpdateTime:         strings.TrimSpace(ctpData.UpdateTime.String()),
		UpdateMillisec:     int(ctpData.UpdateMillisec),
		LastPrice:          normalizePrice(float64(ctpData.LastPrice)),
		PreSettlementPrice: normalizePrice(float64(ctpData.PreSettlementPrice)),
		PreClosePrice:      normalizePrice(float64(ctpData.PreClosePrice)),
		PreOpenInterest:    normalizePrice(float64(ctpData.PreOpenInterest)),
		OpenPrice:          normalizePrice(float64(ctpData.OpenPrice)),
		HighestPrice:       normalizePrice(float64(ctpData.HighestPrice)),
		LowestPrice:        normalizePrice(float64(ctpData.LowestPrice)),
		ClosePrice:         normalizePrice(float64(ctpData.ClosePrice)),
		SettlementPrice:    normalizePrice(float64(ctpData.SettlementPrice)),
		UpperLimitPrice:    normalizePrice(float64(ctpData.UpperLimitPrice)),
		LowerLimitPrice:    normalizePrice(float64(ctpData.LowerLimitPrice)),
		Volume:             int(ctpData.Volume),
		Turnover:           float64(ctpData.Turnover),
		OpenInterest:       float64(ctpData.OpenInterest),
		AveragePrice:       normalizePrice(float64(ctpData.AveragePrice)),
		BidPrice1:          normalizePrice(float64(ctpData.BidPrice1)),
		BidVolume1:         int(ctpData.BidVolume1),
		AskPrice1:          normalizePrice(float64(ctpData.AskPrice1)),
		AskVolume1:         int(ctpData.AskVolume1),
		BidPrice2:          normalizePrice(float64(ctpData.BidPrice2)),
		BidVolume2:         int(ctpData.BidVolume2),
		AskPrice2:          normalizePrice(float64(ctpData.AskPrice2)),
		AskVolume2:         int(ctpData.AskVolume2),
		BidPrice3:          normalizePrice(float64(ctpData.BidPrice3)),
		BidVolume3:         int(ctpData.BidVolume3),
		AskPrice3:          normalizePrice(float64(ctpData.AskPrice3)),
		AskVolume3:         int(ctpData.AskVolume3),
		BidPrice4:          normalizePrice(float64(ctpData.BidPrice4)),
		BidVolume4:         int(ctpData.BidVolume4),
		AskPrice4:          normalizePrice(float64(ctpData.AskPrice4)),
		AskVolume4:         int(ctpData.AskVolume4),
		BidPrice5:          normalizePrice(float64(ctpData.BidPrice5)),
		BidVolume5:         int(ctpData.BidVolume5),
		AskPrice5:          normalizePrice(float64(ctpData.AskPrice5)),
		AskVolume5:         int(ctpData.AskVolume5),
	}

	// 计算时间戳和格式化日期时间
	data.TimestampMs = calculateTimestamp(data.TradingDay, data.UpdateTime, data.UpdateMillisec)
	data.Datetime = formatDatetime(data.TradingDay, data.UpdateTime, data.UpdateMillisec)

	// 转换为 map
	result := make(map[string]interface{})
	bytes, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal market data: %w", err)
	}

	if err := json.Unmarshal(bytes, &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal to map: %w", err)
	}

	return result, nil
}

// ConvertCTPToStruct 将 CTP 行情数据转换为结构体
// 使用对象池减少内存分配
// 调用者负责在使用完毕后调用 PutMarketData 归还对象
func ConvertCTPToStruct(ctpData *thost.CThostFtdcDepthMarketDataField) (*DepthMarketData, error) {
	if ctpData == nil {
		return nil, fmt.Errorf("ctpData is nil")
	}

	// 从对象池获取实例
	data := GetMarketData()

	// 填充数据
	data.InstrumentID = strings.TrimSpace(ctpData.InstrumentID.String())
	data.TradingDay = strings.TrimSpace(ctpData.TradingDay.String())
	data.ActionDay = strings.TrimSpace(ctpData.ActionDay.String())
	data.UpdateTime = strings.TrimSpace(ctpData.UpdateTime.String())
	data.UpdateMillisec = int(ctpData.UpdateMillisec)
	data.LastPrice = normalizePrice(float64(ctpData.LastPrice))
	data.PreSettlementPrice = normalizePrice(float64(ctpData.PreSettlementPrice))
	data.PreClosePrice = normalizePrice(float64(ctpData.PreClosePrice))
	data.PreOpenInterest = normalizePrice(float64(ctpData.PreOpenInterest))
	data.OpenPrice = normalizePrice(float64(ctpData.OpenPrice))
	data.HighestPrice = normalizePrice(float64(ctpData.HighestPrice))
	data.LowestPrice = normalizePrice(float64(ctpData.LowestPrice))
	data.ClosePrice = normalizePrice(float64(ctpData.ClosePrice))
	data.SettlementPrice = normalizePrice(float64(ctpData.SettlementPrice))
	data.UpperLimitPrice = normalizePrice(float64(ctpData.UpperLimitPrice))
	data.LowerLimitPrice = normalizePrice(float64(ctpData.LowerLimitPrice))
	data.Volume = int(ctpData.Volume)
	data.Turnover = float64(ctpData.Turnover)
	data.OpenInterest = float64(ctpData.OpenInterest)
	data.AveragePrice = normalizePrice(float64(ctpData.AveragePrice))
	data.BidPrice1 = normalizePrice(float64(ctpData.BidPrice1))
	data.BidVolume1 = int(ctpData.BidVolume1)
	data.AskPrice1 = normalizePrice(float64(ctpData.AskPrice1))
	data.AskVolume1 = int(ctpData.AskVolume1)
	data.BidPrice2 = normalizePrice(float64(ctpData.BidPrice2))
	data.BidVolume2 = int(ctpData.BidVolume2)
	data.AskPrice2 = normalizePrice(float64(ctpData.AskPrice2))
	data.AskVolume2 = int(ctpData.AskVolume2)
	data.BidPrice3 = normalizePrice(float64(ctpData.BidPrice3))
	data.BidVolume3 = int(ctpData.BidVolume3)
	data.AskPrice3 = normalizePrice(float64(ctpData.AskPrice3))
	data.AskVolume3 = int(ctpData.AskVolume3)
	data.BidPrice4 = normalizePrice(float64(ctpData.BidPrice4))
	data.BidVolume4 = int(ctpData.BidVolume4)
	data.AskPrice4 = normalizePrice(float64(ctpData.AskPrice4))
	data.AskVolume4 = int(ctpData.AskVolume4)
	data.BidPrice5 = normalizePrice(float64(ctpData.BidPrice5))
	data.BidVolume5 = int(ctpData.BidVolume5)
	data.AskPrice5 = normalizePrice(float64(ctpData.AskPrice5))
	data.AskVolume5 = int(ctpData.AskVolume5)

	// 计算时间戳和格式化日期时间
	data.TimestampMs = calculateTimestamp(data.TradingDay, data.UpdateTime, data.UpdateMillisec)
	data.Datetime = formatDatetime(data.TradingDay, data.UpdateTime, data.UpdateMillisec)

	return data, nil
}

// calculateTimestamp 计算毫秒时间戳
// tradingDay: 格式 "20250110"
// updateTime: 格式 "09:30:15"
// updateMillisec: 毫秒部分 0-999
func calculateTimestamp(tradingDay, updateTime string, updateMillisec int) int64 {
	if tradingDay == "" || updateTime == "" {
		return time.Now().UnixMilli()
	}

	// 解析交易日期
	dateStr := fmt.Sprintf("%s %s", tradingDay, updateTime)
	t, err := time.ParseInLocation("20060102 15:04:05", dateStr, time.Local)
	if err != nil {
		// 解析失败，返回当前时间
		return time.Now().UnixMilli()
	}

	// 添加毫秒部分
	timestampMs := t.UnixMilli() + int64(updateMillisec)

	return timestampMs
}

// formatDatetime 格式化日期时间字符串
// 返回格式: "2025-01-10 09:30:15.123"
func formatDatetime(tradingDay, updateTime string, updateMillisec int) string {
	if tradingDay == "" || updateTime == "" {
		return time.Now().Format("2006-01-02 15:04:05.000")
	}

	// 解析交易日期
	dateStr := fmt.Sprintf("%s %s", tradingDay, updateTime)
	t, err := time.ParseInLocation("20060102 15:04:05", dateStr, time.Local)
	if err != nil {
		// 解析失败，返回当前时间
		return time.Now().Format("2006-01-02 15:04:05.000")
	}

	// 格式化为标准格式，添加毫秒
	return fmt.Sprintf("%s.%03d", t.Format("2006-01-02 15:04:05"), updateMillisec)
}

// normalizePrice 规范化价格值
// CTP 使用 DBL_MAX (1.7976931348623157e+308) 表示无效价格
// 将无效价格转换为 0
func normalizePrice(price float64) float64 {
	// 检查是否为无效值
	if math.IsNaN(price) || math.IsInf(price, 0) {
		return 0
	}

	// CTP 使用 DBL_MAX 表示无效价格
	// 检查是否接近 DBL_MAX
	if price > 1e100 {
		return 0
	}

	// 检查是否为负的无效值
	if price < -1e100 {
		return 0
	}

	return price
}
