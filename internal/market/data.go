package market

import "sync"

// DepthMarketData 深度行情数据结构
// 包含所有标准的 CTP 行情字段
type DepthMarketData struct {
	// 基本信息
	InstrumentID   string `json:"instrument_id"`   // 合约代码
	TradingDay     string `json:"trading_day"`     // 交易日
	ActionDay      string `json:"action_day"`      // 业务日期
	UpdateTime     string `json:"update_time"`     // 最后修改时间
	UpdateMillisec int    `json:"update_millisec"` // 最后修改毫秒

	// 时间戳
	TimestampMs int64  `json:"timestamp"` // 毫秒时间戳
	Datetime    string `json:"datetime"`  // 格式化的日期时间字符串

	// 价格信息
	LastPrice          float64 `json:"last_price"`           // 最新价
	PreSettlementPrice float64 `json:"pre_settlement_price"` // 上次结算价
	PreClosePrice      float64 `json:"pre_close_price"`      // 昨收盘
	PreOpenInterest    float64 `json:"pre_open_interest"`    // 昨持仓量
	OpenPrice          float64 `json:"open_price"`           // 今开盘
	HighestPrice       float64 `json:"highest_price"`        // 最高价
	LowestPrice        float64 `json:"lowest_price"`         // 最低价
	ClosePrice         float64 `json:"close_price"`          // 今收盘
	SettlementPrice    float64 `json:"settlement_price"`     // 本次结算价
	UpperLimitPrice    float64 `json:"upper_limit_price"`    // 涨停板价
	LowerLimitPrice    float64 `json:"lower_limit_price"`    // 跌停板价

	// 成交信息
	Volume       int     `json:"volume"`        // 数量
	Turnover     float64 `json:"turnover"`      // 成交金额
	OpenInterest float64 `json:"open_interest"` // 持仓量
	AveragePrice float64 `json:"average_price"` // 当日均价

	// 买卖盘口
	BidPrice1  float64 `json:"bid_price1"`  // 申买价一
	BidVolume1 int     `json:"bid_volume1"` // 申买量一
	AskPrice1  float64 `json:"ask_price1"`  // 申卖价一
	AskVolume1 int     `json:"ask_volume1"` // 申卖量一

	BidPrice2  float64 `json:"bid_price2,omitempty"`  // 申买价二
	BidVolume2 int     `json:"bid_volume2,omitempty"` // 申买量二
	AskPrice2  float64 `json:"ask_price2,omitempty"`  // 申卖价二
	AskVolume2 int     `json:"ask_volume2,omitempty"` // 申卖量二

	BidPrice3  float64 `json:"bid_price3,omitempty"`  // 申买价三
	BidVolume3 int     `json:"bid_volume3,omitempty"` // 申买量三
	AskPrice3  float64 `json:"ask_price3,omitempty"`  // 申卖价三
	AskVolume3 int     `json:"ask_volume3,omitempty"` // 申卖量三

	BidPrice4  float64 `json:"bid_price4,omitempty"`  // 申买价四
	BidVolume4 int     `json:"bid_volume4,omitempty"` // 申买量四
	AskPrice4  float64 `json:"ask_price4,omitempty"`  // 申卖价四
	AskVolume4 int     `json:"ask_volume4,omitempty"` // 申卖量四

	BidPrice5  float64 `json:"bid_price5,omitempty"`  // 申买价五
	BidVolume5 int     `json:"bid_volume5,omitempty"` // 申买量五
	AskPrice5  float64 `json:"ask_price5,omitempty"`  // 申卖价五
	AskVolume5 int     `json:"ask_volume5,omitempty"` // 申卖量五
}

// IsValid 检查行情数据是否有效
func (d *DepthMarketData) IsValid() bool {
	return d.InstrumentID != "" && d.TradingDay != ""
}

// HasValidPrice 检查是否有有效的价格数据
func (d *DepthMarketData) HasValidPrice() bool {
	return d.LastPrice > 0 || d.BidPrice1 > 0 || d.AskPrice1 > 0
}

// marketDataPool 是 DepthMarketData 的对象池
// 使用 sync.Pool 减少内存分配和 GC 压力
var marketDataPool = sync.Pool{
	New: func() interface{} {
		return &DepthMarketData{}
	},
}

// GetMarketData 从对象池获取一个 DepthMarketData 实例
// 使用完毕后应调用 PutMarketData 归还到池中
func GetMarketData() *DepthMarketData {
	return marketDataPool.Get().(*DepthMarketData)
}

// PutMarketData 将 DepthMarketData 实例归还到对象池
// 在归还前会重置所有字段
func PutMarketData(data *DepthMarketData) {
	if data == nil {
		return
	}

	// 重置所有字段
	data.Reset()

	// 归还到池中
	marketDataPool.Put(data)
}

// Reset 重置所有字段为零值
// 在归还到对象池前调用，避免数据污染
func (d *DepthMarketData) Reset() {
	// 基本信息
	d.InstrumentID = ""
	d.TradingDay = ""
	d.ActionDay = ""
	d.UpdateTime = ""
	d.UpdateMillisec = 0

	// 时间戳
	d.TimestampMs = 0
	d.Datetime = ""

	// 价格信息
	d.LastPrice = 0
	d.PreSettlementPrice = 0
	d.PreClosePrice = 0
	d.PreOpenInterest = 0
	d.OpenPrice = 0
	d.HighestPrice = 0
	d.LowestPrice = 0
	d.ClosePrice = 0
	d.SettlementPrice = 0
	d.UpperLimitPrice = 0
	d.LowerLimitPrice = 0

	// 成交信息
	d.Volume = 0
	d.Turnover = 0
	d.OpenInterest = 0
	d.AveragePrice = 0

	// 买卖盘口
	d.BidPrice1 = 0
	d.BidVolume1 = 0
	d.AskPrice1 = 0
	d.AskVolume1 = 0

	d.BidPrice2 = 0
	d.BidVolume2 = 0
	d.AskPrice2 = 0
	d.AskVolume2 = 0

	d.BidPrice3 = 0
	d.BidVolume3 = 0
	d.AskPrice3 = 0
	d.AskVolume3 = 0

	d.BidPrice4 = 0
	d.BidVolume4 = 0
	d.AskPrice4 = 0
	d.AskVolume4 = 0

	d.BidPrice5 = 0
	d.BidVolume5 = 0
	d.AskPrice5 = 0
	d.AskVolume5 = 0
}
