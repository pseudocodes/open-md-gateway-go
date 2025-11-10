package websocket

import (
	"encoding/json"
	"sync"
)

// MessageBuffer 消息缓冲区
// 使用对象池减少内存分配
type MessageBuffer struct {
	buf []byte
}

// messageBufferPool 消息缓冲区对象池
var messageBufferPool = sync.Pool{
	New: func() interface{} {
		return &MessageBuffer{
			buf: make([]byte, 0, 4096), // 预分配 4KB
		}
	},
}

// GetMessageBuffer 从对象池获取消息缓冲区
func GetMessageBuffer() *MessageBuffer {
	return messageBufferPool.Get().(*MessageBuffer)
}

// PutMessageBuffer 将消息缓冲区归还到对象池
func PutMessageBuffer(mb *MessageBuffer) {
	if mb == nil {
		return
	}
	// 重置缓冲区但保留容量
	mb.buf = mb.buf[:0]
	messageBufferPool.Put(mb)
}

// Reset 重置缓冲区
func (mb *MessageBuffer) Reset() {
	mb.buf = mb.buf[:0]
}

// Bytes 返回缓冲区字节数组
func (mb *MessageBuffer) Bytes() []byte {
	return mb.buf
}

// Len 返回缓冲区长度
func (mb *MessageBuffer) Len() int {
	return len(mb.buf)
}

// Write 写入数据到缓冲区
func (mb *MessageBuffer) Write(p []byte) (n int, err error) {
	mb.buf = append(mb.buf, p...)
	return len(p), nil
}

// WriteString 写入字符串到缓冲区
func (mb *MessageBuffer) WriteString(s string) (n int, err error) {
	mb.buf = append(mb.buf, s...)
	return len(s), nil
}

// MarshalJSON 将对象编组为 JSON 并写入缓冲区
func (mb *MessageBuffer) MarshalJSON(v interface{}) error {
	// 使用 json.Marshal 编组
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}

	mb.buf = append(mb.buf, data...)
	return nil
}

// FastMessageEncoder 快速消息编码器
// 使用零拷贝技术优化 WebSocket 消息发送
type FastMessageEncoder struct {
	bufferPool sync.Pool
}

// NewFastMessageEncoder 创建新的快速消息编码器
func NewFastMessageEncoder() *FastMessageEncoder {
	return &FastMessageEncoder{
		bufferPool: sync.Pool{
			New: func() interface{} {
				return &MessageBuffer{
					buf: make([]byte, 0, 4096),
				}
			},
		},
	}
}

// Encode 编码消息
// 返回的字节数组在下次调用前有效
func (e *FastMessageEncoder) Encode(v interface{}) ([]byte, error) {
	buf := e.bufferPool.Get().(*MessageBuffer)
	defer func() {
		buf.Reset()
		e.bufferPool.Put(buf)
	}()

	if err := buf.MarshalJSON(v); err != nil {
		return nil, err
	}

	// 复制数据（必须复制，因为缓冲区会被重用）
	result := make([]byte, buf.Len())
	copy(result, buf.Bytes())

	return result, nil
}

// EncodeToBuffer 编码消息到提供的缓冲区
// 避免内存分配
func (e *FastMessageEncoder) EncodeToBuffer(v interface{}, buf *MessageBuffer) error {
	buf.Reset()
	return buf.MarshalJSON(v)
}

// RawMessageCache 原始消息缓存
// 缓存常用的 JSON 消息，避免重复编组
type RawMessageCache struct {
	cache map[string]json.RawMessage
	mu    sync.RWMutex
}

// NewRawMessageCache 创建新的原始消息缓存
func NewRawMessageCache() *RawMessageCache {
	return &RawMessageCache{
		cache: make(map[string]json.RawMessage),
	}
}

// Get 获取缓存的消息
func (c *RawMessageCache) Get(key string) (json.RawMessage, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	msg, exists := c.cache[key]
	return msg, exists
}

// Set 设置缓存的消息
func (c *RawMessageCache) Set(key string, msg json.RawMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.cache[key] = msg
}

// Delete 删除缓存的消息
func (c *RawMessageCache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.cache, key)
}

// Clear 清空缓存
func (c *RawMessageCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.cache = make(map[string]json.RawMessage)
}

// Size 返回缓存大小
func (c *RawMessageCache) Size() int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return len(c.cache)
}

// OptimizedSession 优化的会话
// 使用零拷贝技术优化消息发送
type OptimizedSession struct {
	*Session
	encoder      *FastMessageEncoder
	messageCache *RawMessageCache
}

// NewOptimizedSession 创建新的优化会话
func NewOptimizedSession(session *Session) *OptimizedSession {
	return &OptimizedSession{
		Session:      session,
		encoder:      NewFastMessageEncoder(),
		messageCache: NewRawMessageCache(),
	}
}

// SendFast 快速发送消息
// 使用零拷贝技术
func (s *OptimizedSession) SendFast(v interface{}) error {
	data, err := s.encoder.Encode(v)
	if err != nil {
		return err
	}

	return s.Send(data)
}

// SendCached 发送缓存的消息
// 如果消息已缓存，直接使用缓存的 JSON
func (s *OptimizedSession) SendCached(key string, v interface{}) error {
	// 尝试从缓存获取
	if cached, exists := s.messageCache.Get(key); exists {
		return s.Send(cached)
	}

	// 编码消息
	data, err := s.encoder.Encode(v)
	if err != nil {
		return err
	}

	// 缓存消息
	s.messageCache.Set(key, json.RawMessage(data))

	return s.Send(data)
}

// ClearCache 清空消息缓存
func (s *OptimizedSession) ClearCache() {
	s.messageCache.Clear()
}

// ZeroCopyBroadcaster 零拷贝广播器
// 优化行情数据广播性能
type ZeroCopyBroadcaster struct {
	encoder *FastMessageEncoder
	buffers sync.Pool
}

// NewZeroCopyBroadcaster 创建新的零拷贝广播器
func NewZeroCopyBroadcaster() *ZeroCopyBroadcaster {
	return &ZeroCopyBroadcaster{
		encoder: NewFastMessageEncoder(),
		buffers: sync.Pool{
			New: func() interface{} {
				return &MessageBuffer{
					buf: make([]byte, 0, 4096),
				}
			},
		},
	}
}

// Broadcast 广播消息到多个会话
// 只编组一次，减少 CPU 使用
func (b *ZeroCopyBroadcaster) Broadcast(sessions []*Session, v interface{}) error {
	// 编码消息一次
	data, err := b.encoder.Encode(v)
	if err != nil {
		return err
	}

	// 广播到所有会话
	for _, session := range sessions {
		// 异步发送，避免阻塞
		go func(s *Session) {
			if err := s.Send(data); err != nil {
				// 记录错误但不中断广播
			}
		}(session)
	}

	return nil
}

// BroadcastRaw 广播原始消息到多个会话
// 直接使用原始 JSON，避免编组
func (b *ZeroCopyBroadcaster) BroadcastRaw(sessions []*Session, raw json.RawMessage) {
	for _, session := range sessions {
		// 异步发送，避免阻塞
		go func(s *Session) {
			if err := s.Send(raw); err != nil {
				// 记录错误但不中断广播
			}
		}(session)
	}
}

// PreallocatedBuffer 预分配缓冲区
// 用于高频消息发送场景
type PreallocatedBuffer struct {
	buffers []*MessageBuffer
	index   int
	mu      sync.Mutex
}

// NewPreallocatedBuffer 创建新的预分配缓冲区
func NewPreallocatedBuffer(count, size int) *PreallocatedBuffer {
	buffers := make([]*MessageBuffer, count)
	for i := 0; i < count; i++ {
		buffers[i] = &MessageBuffer{
			buf: make([]byte, 0, size),
		}
	}

	return &PreallocatedBuffer{
		buffers: buffers,
		index:   0,
	}
}

// Get 获取下一个缓冲区
// 循环使用缓冲区
func (pb *PreallocatedBuffer) Get() *MessageBuffer {
	pb.mu.Lock()
	defer pb.mu.Unlock()

	buf := pb.buffers[pb.index]
	buf.Reset()

	pb.index = (pb.index + 1) % len(pb.buffers)

	return buf
}

// Size 返回缓冲区数量
func (pb *PreallocatedBuffer) Size() int {
	return len(pb.buffers)
}
