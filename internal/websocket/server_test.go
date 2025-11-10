package websocket

import (
	"testing"
	"time"

	"github.com/pseudocodes/open-md-gateway-go/internal/config"
	"github.com/pseudocodes/open-md-gateway-go/internal/ctp"
	"github.com/pseudocodes/open-md-gateway-go/internal/dispatcher"
)

func TestNewServer(t *testing.T) {
	// 创建模拟的配置
	cfg := &config.Config{
		WebSocketPort: 7799,
	}

	// 创建模拟的 CTP 管理器和分发器
	ctpManager := ctp.NewManager(cfg)
	disp := dispatcher.NewDispatcher(ctpManager, dispatcher.StrategyConnectionQuality)

	// 创建 WebSocket 服务器
	server := NewServer(":7799", disp, nil)

	if server == nil {
		t.Fatal("Failed to create server")
	}

	if server.addr != ":7799" {
		t.Errorf("Expected addr :7799, got %s", server.addr)
	}

	if server.dispatcher != disp {
		t.Error("Dispatcher not set correctly")
	}

	if server.sessions == nil {
		t.Error("Sessions map not initialized")
	}

	if server.stopChan == nil {
		t.Error("Stop channel not initialized")
	}
}

func TestServerSessionManagement(t *testing.T) {
	cfg := &config.Config{
		WebSocketPort: 7799,
	}
	ctpManager := ctp.NewManager(cfg)
	disp := dispatcher.NewDispatcher(ctpManager, dispatcher.StrategyConnectionQuality)
	server := NewServer(":7799", disp, nil)

	// 测试初始状态
	if count := server.GetSessionCount(); count != 0 {
		t.Errorf("Expected 0 sessions, got %d", count)
	}

	// 测试获取不存在的会话
	_, exists := server.GetSession("nonexistent")
	if exists {
		t.Error("Expected session not to exist")
	}

	// 测试获取所有会话
	sessions := server.GetAllSessions()
	if len(sessions) != 0 {
		t.Errorf("Expected 0 sessions, got %d", len(sessions))
	}
}

func TestServerStatistics(t *testing.T) {
	cfg := &config.Config{
		WebSocketPort: 7799,
	}
	ctpManager := ctp.NewManager(cfg)
	disp := dispatcher.NewDispatcher(ctpManager, dispatcher.StrategyConnectionQuality)
	server := NewServer(":7799", disp, nil)

	stats := server.GetStatistics()
	if stats == nil {
		t.Fatal("Statistics should not be nil")
	}

	activeSessions, ok := stats["active_sessions"].(int)
	if !ok {
		t.Error("active_sessions should be an int")
	}

	if activeSessions != 0 {
		t.Errorf("Expected 0 active sessions, got %d", activeSessions)
	}
}

func TestGenerateSessionID(t *testing.T) {
	id1 := generateSessionID()
	id2 := generateSessionID()

	if id1 == "" {
		t.Error("Session ID should not be empty")
	}

	if id2 == "" {
		t.Error("Session ID should not be empty")
	}

	if id1 == id2 {
		t.Error("Session IDs should be unique")
	}

	// UUID 格式检查（基本检查）
	if len(id1) != 36 {
		t.Errorf("Expected UUID length 36, got %d", len(id1))
	}
}

func TestRemoveExchangePrefix(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"SHFE.rb2501", "rb2501"},
		{"DCE.m2501", "m2501"},
		{"CZCE.SR501", "SR501"},
		{"rb2501", "rb2501"},
		{"", ""},
		{"SHFE.", ""},
	}

	for _, tt := range tests {
		result := removeExchangePrefix(tt.input)
		if result != tt.expected {
			t.Errorf("removeExchangePrefix(%q) = %q, want %q", tt.input, result, tt.expected)
		}
	}
}

func TestServerStartStop(t *testing.T) {
	cfg := &config.Config{
		WebSocketPort: 17799,
	}
	ctpManager := ctp.NewManager(cfg)
	disp := dispatcher.NewDispatcher(ctpManager, dispatcher.StrategyConnectionQuality)
	server := NewServer(":17799", disp, nil) // 使用不同的端口避免冲突

	// 启动服务器
	if err := server.Start(); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}

	// 等待服务器启动
	time.Sleep(100 * time.Millisecond)

	// 停止服务器
	if err := server.Stop(); err != nil {
		t.Fatalf("Failed to stop server: %v", err)
	}
}
