package market

import (
	"testing"

	"github.com/pseudocodes/go2ctp/thost"
)

func TestConvertCTPToJSON(t *testing.T) {
	// 创建测试数据
	ctpData := &thost.CThostFtdcDepthMarketDataField{
		UpdateMillisec:     123,
		LastPrice:          4180.0,
		PreSettlementPrice: 4175.0,
		PreClosePrice:      4175.0,
		OpenPrice:          4178.0,
		HighestPrice:       4185.0,
		LowestPrice:        4175.0,
		Volume:             12345,
		Turnover:           51543750.0,
		OpenInterest:       123456.0,
		BidPrice1:          4179.0,
		BidVolume1:         100,
		AskPrice1:          4180.0,
		AskVolume1:         150,
	}

	// 设置字符串字段
	copy(ctpData.InstrumentID[:], "rb2505")
	copy(ctpData.TradingDay[:], "20250110")
	copy(ctpData.ActionDay[:], "20250110")
	copy(ctpData.UpdateTime[:], "09:30:15")

	// 转换
	result, err := ConvertCTPToJSON(ctpData)
	if err != nil {
		t.Fatalf("ConvertCTPToJSON failed: %v", err)
	}

	// 验证基本字段
	if result["instrument_id"] != "rb2505" {
		t.Errorf("Expected instrument_id=rb2505, got %v", result["instrument_id"])
	}

	if result["last_price"] != 4180.0 {
		t.Errorf("Expected last_price=4180.0, got %v", result["last_price"])
	}

	if result["volume"] != float64(12345) {
		t.Errorf("Expected volume=12345, got %v", result["volume"])
	}

	// 验证时间戳字段存在
	if _, ok := result["timestamp"]; !ok {
		t.Error("timestamp field is missing")
	}

	if _, ok := result["datetime"]; !ok {
		t.Error("datetime field is missing")
	}
}

func TestConvertCTPToStruct(t *testing.T) {
	// 创建测试数据
	ctpData := &thost.CThostFtdcDepthMarketDataField{
		UpdateMillisec:     123,
		LastPrice:          4180.0,
		PreSettlementPrice: 4175.0,
		PreClosePrice:      4175.0,
		OpenPrice:          4178.0,
		HighestPrice:       4185.0,
		LowestPrice:        4175.0,
		Volume:             12345,
		Turnover:           51543750.0,
		OpenInterest:       123456.0,
		BidPrice1:          4179.0,
		BidVolume1:         100,
		AskPrice1:          4180.0,
		AskVolume1:         150,
	}

	// 设置字符串字段
	copy(ctpData.InstrumentID[:], "rb2505")
	copy(ctpData.TradingDay[:], "20250110")
	copy(ctpData.ActionDay[:], "20250110")
	copy(ctpData.UpdateTime[:], "09:30:15")

	result, err := ConvertCTPToStruct(ctpData)
	if err != nil {
		t.Fatalf("ConvertCTPToStruct failed: %v", err)
	}

	if result.InstrumentID != "rb2505" {
		t.Errorf("Expected InstrumentID=rb2505, got %s", result.InstrumentID)
	}

	if result.LastPrice != 4180.0 {
		t.Errorf("Expected LastPrice=4180.0, got %f", result.LastPrice)
	}

	if result.Volume != 12345 {
		t.Errorf("Expected Volume=12345, got %d", result.Volume)
	}

	if result.TimestampMs == 0 {
		t.Error("TimestampMs should not be 0")
	}

	if result.Datetime == "" {
		t.Error("Datetime should not be empty")
	}
}

func TestNormalizePrice(t *testing.T) {
	tests := []struct {
		name     string
		input    float64
		expected float64
	}{
		{"Valid price", 4180.0, 4180.0},
		{"Zero price", 0.0, 0.0},
		{"Large invalid price", 1e200, 0.0},
		{"Negative invalid price", -1e200, 0.0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := normalizePrice(tt.input)
			if result != tt.expected {
				t.Errorf("normalizePrice(%f) = %f, want %f", tt.input, result, tt.expected)
			}
		})
	}
}

func TestCalculateTimestamp(t *testing.T) {
	timestamp := calculateTimestamp("20250110", "09:30:15", 123)
	if timestamp == 0 {
		t.Error("calculateTimestamp returned 0")
	}

	// 验证时间戳是合理的（应该是 2025 年的某个时间）
	// 2025-01-01 00:00:00 的时间戳约为 1735689600000 毫秒
	if timestamp < 1735689600000 {
		t.Errorf("Timestamp %d seems too old", timestamp)
	}
}

func TestFormatDatetime(t *testing.T) {
	datetime := formatDatetime("20250110", "09:30:15", 123)
	expected := "2025-01-10 09:30:15.123"
	if datetime != expected {
		t.Errorf("formatDatetime() = %s, want %s", datetime, expected)
	}
}
