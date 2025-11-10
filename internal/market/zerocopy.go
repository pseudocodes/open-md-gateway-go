package market

import (
	"encoding/json"
	"fmt"
	"sync"

	"github.com/pseudocodes/go2ctp/thost"
)

// RawMarketData 使用 json.RawMessage 的行情数据
// 避免不必要的编组/解组，减少内存分配和复制
type RawMarketData struct {
	InstrumentID string          `json:"instrument_id"`
	Raw          json.RawMessage `json:"-"` // 原始 JSON 数据
}

// rawMessagePool 是 json.RawMessage 的对象池
// 减少内存分配
var rawMessagePool = sync.Pool{
	New: func() interface{} {
		// 预分配 2KB 的缓冲区，足够容纳大多数行情数据
		buf := make([]byte, 0, 2048)
		return &buf
	},
}

// GetRawMessageBuffer 从对象池获取缓冲区
func GetRawMessageBuffer() *[]byte {
	return rawMessagePool.Get().(*[]byte)
}

// PutRawMessageBuffer 将缓冲区归还到对象池
func PutRawMessageBuffer(buf *[]byte) {
	if buf == nil {
		return
	}
	// 重置缓冲区但保留容量
	*buf = (*buf)[:0]
	rawMessagePool.Put(buf)
}

// ConvertCTPToRawJSON 将 CTP 行情数据转换为 json.RawMessage
// 使用对象池减少内存分配
// 调用者负责在使用完毕后调用 PutRawMessageBuffer 归还缓冲区
func ConvertCTPToRawJSON(ctpData *thost.CThostFtdcDepthMarketDataField) (json.RawMessage, error) {
	if ctpData == nil {
		return nil, fmt.Errorf("ctpData is nil")
	}

	// 从对象池获取 DepthMarketData
	data, err := ConvertCTPToStruct(ctpData)
	if err != nil {
		return nil, err
	}
	defer PutMarketData(data) // 使用完毕后归还

	// 从对象池获取缓冲区
	buf := GetRawMessageBuffer()

	// 使用 json.Encoder 直接编码到缓冲区
	// 避免中间分配
	jsonData, err := json.Marshal(data)
	if err != nil {
		PutRawMessageBuffer(buf)
		return nil, fmt.Errorf("failed to marshal market data: %w", err)
	}

	// 复制到缓冲区
	*buf = append(*buf, jsonData...)

	// 创建 RawMessage（不复制数据）
	raw := json.RawMessage(*buf)

	return raw, nil
}

// ConvertCTPToRawJSONWithBuffer 将 CTP 行情数据转换为 json.RawMessage
// 使用提供的缓冲区，避免内存分配
func ConvertCTPToRawJSONWithBuffer(ctpData *thost.CThostFtdcDepthMarketDataField, buf *[]byte) (json.RawMessage, error) {
	if ctpData == nil {
		return nil, fmt.Errorf("ctpData is nil")
	}

	if buf == nil {
		return nil, fmt.Errorf("buffer is nil")
	}

	// 从对象池获取 DepthMarketData
	data, err := ConvertCTPToStruct(ctpData)
	if err != nil {
		return nil, err
	}
	defer PutMarketData(data) // 使用完毕后归还

	// 重置缓冲区
	*buf = (*buf)[:0]

	// 编码到缓冲区
	jsonData, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal market data: %w", err)
	}

	// 复制到缓冲区
	*buf = append(*buf, jsonData...)

	// 创建 RawMessage（不复制数据）
	raw := json.RawMessage(*buf)

	return raw, nil
}

// FastMarketDataConverter 快速行情数据转换器
// 使用零拷贝技术和对象池优化性能
type FastMarketDataConverter struct {
	// 缓冲区池
	bufferPool sync.Pool
}

// NewFastMarketDataConverter 创建新的快速转换器
func NewFastMarketDataConverter() *FastMarketDataConverter {
	return &FastMarketDataConverter{
		bufferPool: sync.Pool{
			New: func() interface{} {
				buf := make([]byte, 0, 2048)
				return &buf
			},
		},
	}
}

// Convert 转换 CTP 行情数据为 JSON 字节数组
// 使用对象池和零拷贝技术
func (c *FastMarketDataConverter) Convert(ctpData *thost.CThostFtdcDepthMarketDataField) ([]byte, error) {
	if ctpData == nil {
		return nil, fmt.Errorf("ctpData is nil")
	}

	// 从对象池获取 DepthMarketData
	data, err := ConvertCTPToStruct(ctpData)
	if err != nil {
		return nil, err
	}
	defer PutMarketData(data) // 使用完毕后归还

	// 从缓冲区池获取缓冲区
	buf := c.bufferPool.Get().(*[]byte)
	defer func() {
		// 归还缓冲区
		*buf = (*buf)[:0]
		c.bufferPool.Put(buf)
	}()

	// 编码到缓冲区
	jsonData, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal market data: %w", err)
	}

	// 复制数据（必须复制，因为缓冲区会被重用）
	result := make([]byte, len(jsonData))
	copy(result, jsonData)

	return result, nil
}

// ConvertToMap 转换 CTP 行情数据为 map
// 使用对象池减少内存分配
func (c *FastMarketDataConverter) ConvertToMap(ctpData *thost.CThostFtdcDepthMarketDataField) (map[string]interface{}, error) {
	if ctpData == nil {
		return nil, fmt.Errorf("ctpData is nil")
	}

	// 从对象池获取 DepthMarketData
	data, err := ConvertCTPToStruct(ctpData)
	if err != nil {
		return nil, err
	}
	defer PutMarketData(data) // 使用完毕后归还

	// 从缓冲区池获取缓冲区
	buf := c.bufferPool.Get().(*[]byte)
	defer func() {
		*buf = (*buf)[:0]
		c.bufferPool.Put(buf)
	}()

	// 编码到缓冲区
	jsonData, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal market data: %w", err)
	}

	// 解码为 map
	var result map[string]interface{}
	if err := json.Unmarshal(jsonData, &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal to map: %w", err)
	}

	return result, nil
}

// BatchConverter 批量转换器
// 用于批量转换多个行情数据，进一步优化性能
type BatchConverter struct {
	converter *FastMarketDataConverter
	results   [][]byte
	mu        sync.Mutex
}

// NewBatchConverter 创建新的批量转换器
func NewBatchConverter() *BatchConverter {
	return &BatchConverter{
		converter: NewFastMarketDataConverter(),
		results:   make([][]byte, 0, 100),
	}
}

// Add 添加 CTP 行情数据到批量转换队列
func (bc *BatchConverter) Add(ctpData *thost.CThostFtdcDepthMarketDataField) error {
	jsonData, err := bc.converter.Convert(ctpData)
	if err != nil {
		return err
	}

	bc.mu.Lock()
	bc.results = append(bc.results, jsonData)
	bc.mu.Unlock()

	return nil
}

// GetResults 获取所有转换结果
func (bc *BatchConverter) GetResults() [][]byte {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	results := make([][]byte, len(bc.results))
	copy(results, bc.results)
	return results
}

// Clear 清空结果
func (bc *BatchConverter) Clear() {
	bc.mu.Lock()
	bc.results = bc.results[:0]
	bc.mu.Unlock()
}

// Count 返回结果数量
func (bc *BatchConverter) Count() int {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return len(bc.results)
}

// StreamingConverter 流式转换器
// 用于流式处理行情数据，避免内存积累
type StreamingConverter struct {
	converter *FastMarketDataConverter
	output    chan []byte
	errors    chan error
	wg        sync.WaitGroup
}

// NewStreamingConverter 创建新的流式转换器
func NewStreamingConverter(bufferSize int) *StreamingConverter {
	if bufferSize <= 0 {
		bufferSize = 100
	}

	return &StreamingConverter{
		converter: NewFastMarketDataConverter(),
		output:    make(chan []byte, bufferSize),
		errors:    make(chan error, bufferSize),
	}
}

// Convert 转换 CTP 行情数据并发送到输出通道
func (sc *StreamingConverter) Convert(ctpData *thost.CThostFtdcDepthMarketDataField) {
	sc.wg.Add(1)
	go func() {
		defer sc.wg.Done()

		jsonData, err := sc.converter.Convert(ctpData)
		if err != nil {
			select {
			case sc.errors <- err:
			default:
				// 错误通道已满，丢弃错误
			}
			return
		}

		select {
		case sc.output <- jsonData:
		default:
			// 输出通道已满，丢弃数据
		}
	}()
}

// Output 返回输出通道
func (sc *StreamingConverter) Output() <-chan []byte {
	return sc.output
}

// Errors 返回错误通道
func (sc *StreamingConverter) Errors() <-chan error {
	return sc.errors
}

// Close 关闭流式转换器
func (sc *StreamingConverter) Close() {
	sc.wg.Wait()
	close(sc.output)
	close(sc.errors)
}
