package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pseudocodes/open-md-gateway-go/internal/config"
	"github.com/pseudocodes/open-md-gateway-go/internal/ctp"
	"github.com/pseudocodes/open-md-gateway-go/internal/dispatcher"
	"github.com/pseudocodes/open-md-gateway-go/internal/health"
	"github.com/pseudocodes/open-md-gateway-go/internal/redis"
	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
	"github.com/pseudocodes/open-md-gateway-go/internal/websocket"
	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

const (
	version = "1.0.0"
)

// Gateway 主网关结构
type Gateway struct {
	config      *config.Config
	ctpManager  *ctp.Manager
	dispatcher  *dispatcher.Dispatcher
	wsServer    *websocket.Server
	redisClient *redis.Client
	healthCheck *health.HealthChecker
	broadcaster *websocket.Broadcaster
}

func main() {
	// 命令行参数
	var (
		configPath = flag.String("config", "config/simnow_config.json", "配置文件路径")
		multiCTP   = flag.String("multi-ctp", "", "多 CTP 配置文件路径（覆盖 --config）")
		strategy   = flag.String("strategy", "", "负载均衡策略 (round_robin, least_connections, connection_quality, hash_based)")
		showStatus = flag.Bool("status", false, "显示连接状态并退出")
		showHelp   = flag.Bool("help", false, "显示帮助信息")
		logLevel   = flag.String("log-level", "info", "日志级别 (debug, info, warn, error)")
	)

	flag.Parse()

	// 显示帮助
	if *showHelp {
		printHelp()
		os.Exit(0)
	}

	// 初始化日志系统
	if err := logger.InitLogger(*logLevel, true); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}
	defer logger.Sync()

	logger.Info("Starting QA CTP Market Data Gateway (Go version)",
		zap.String("version", version))

	// 确定配置文件路径
	cfgPath := *configPath
	if *multiCTP != "" {
		cfgPath = *multiCTP
	}

	// 加载配置
	cfg, err := config.LoadConfig(cfgPath)
	if err != nil {
		logger.Error("Failed to load config", zap.Error(err))
		os.Exit(1)
	}

	// 如果指定了策略，覆盖配置
	if *strategy != "" {
		cfg.LoadBalanceStrategy = *strategy
	}

	logger.Info("Configuration loaded successfully",
		zap.String("config_path", cfgPath),
		zap.Int("websocket_port", cfg.WebSocketPort),
		zap.Int("connection_count", len(cfg.Connections)),
		zap.String("load_balance_strategy", cfg.LoadBalanceStrategy))

	// 如果是 --status 模式，显示状态并退出
	if *showStatus {
		showConnectionStatus(cfg)
		os.Exit(0)
	}

	// 创建并启动网关
	gateway, err := NewGateway(cfg)
	if err != nil {
		logger.Error("Failed to create gateway", zap.Error(err))
		os.Exit(1)
	}

	// 启动网关
	if err := gateway.Start(); err != nil {
		logger.Error("Failed to start gateway", zap.Error(err))
		os.Exit(1)
	}

	// 等待中断信号
	gateway.WaitForShutdown()

	// 优雅关闭
	if err := gateway.Stop(); err != nil {
		logger.Error("Error during shutdown", zap.Error(err))
		os.Exit(1)
	}

	logger.Info("Gateway shutdown complete")
}

// NewGateway 创建新的网关实例
func NewGateway(cfg *config.Config) (*Gateway, error) {
	gateway := &Gateway{
		config: cfg,
	}

	return gateway, nil
}

// Start 启动网关的所有组件
func (g *Gateway) Start() error {
	logger.Info("Starting gateway components")

	// 1. 初始化统计系统
	logger.Info("Initializing statistics system")
	stats.Init()

	// 2. 初始化 Redis 客户端
	logger.Info("Connecting to Redis",
		zap.String("host", g.config.RedisHost),
		zap.Int("port", g.config.RedisPort))

	redisClient, err := redis.NewClient(g.config.RedisHost, g.config.RedisPort, logger.GetLogger())
	if err != nil {
		logger.Warn("Failed to connect to Redis, continuing without Redis",
			zap.Error(err))
		// Redis 失败不应该阻止网关启动
		g.redisClient = nil
	} else {
		g.redisClient = redisClient
		logger.Info("Redis client connected successfully")
	}

	// 3. 创建 CTP 连接管理器
	logger.Info("Creating CTP connection manager")
	g.ctpManager = ctp.NewManager(g.config)

	// 添加所有配置的连接
	for _, connCfg := range g.config.Connections {
		if !connCfg.Enabled {
			logger.Info("Skipping disabled connection",
				zap.String("connection_id", connCfg.ConnectionID))
			continue
		}

		if err := g.ctpManager.AddConnection(connCfg); err != nil {
			logger.Error("Failed to add connection",
				zap.String("connection_id", connCfg.ConnectionID),
				zap.Error(err))
			// 继续添加其他连接
			continue
		}
	}

	// 4. 创建订阅分发器
	logger.Info("Creating subscription dispatcher",
		zap.String("strategy", g.config.LoadBalanceStrategy))

	strategy := parseLoadBalanceStrategy(g.config.LoadBalanceStrategy)
	g.dispatcher = dispatcher.NewDispatcher(g.ctpManager, strategy)

	// 5. 创建 WebSocket 服务器
	logger.Info("Creating WebSocket server",
		zap.Int("port", g.config.WebSocketPort))

	wsAddr := fmt.Sprintf(":%d", g.config.WebSocketPort)
	g.wsServer = websocket.NewServer(wsAddr, g.dispatcher, g.redisClient)

	// 6. 创建广播器
	logger.Info("Creating market data broadcaster")
	g.broadcaster = websocket.NewBroadcaster(g.wsServer, g.dispatcher, g.redisClient)

	// 7. 注册 CTP 事件处理器
	g.ctpManager.RegisterEventHandler(g.broadcaster)

	// 8. 启动 CTP 连接
	logger.Info("Starting CTP connections")
	if err := g.ctpManager.StartAllConnections(); err != nil {
		logger.Warn("Some CTP connections failed to start", zap.Error(err))
		// 不返回错误，允许部分连接失败
	}

	// 9. 启动健康检查
	logger.Info("Starting health check")
	g.ctpManager.StartHealthCheck()

	// 10. 启动 WebSocket 服务器
	logger.Info("Starting WebSocket server")
	if err := g.wsServer.Start(); err != nil {
		return fmt.Errorf("failed to start WebSocket server: %w", err)
	}

	// 11. 创建健康检查端点
	logger.Info("Creating health check endpoint")
	g.healthCheck = health.NewHealthChecker(g.ctpManager, g.wsServer, g.redisClient)
	go g.healthCheck.Start(":8080")

	logger.Info("Gateway started successfully",
		zap.Int("ctp_connections", g.ctpManager.GetConnectionCount()),
		zap.Int("available_connections", g.ctpManager.GetAvailableConnectionCount()))

	// 打印启动摘要
	g.printStartupSummary()

	return nil
}

// Stop 优雅关闭网关
func (g *Gateway) Stop() error {
	logger.Info("Initiating graceful shutdown")

	// 创建超时上下文（30 秒）
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 使用通道来跟踪关闭进度
	done := make(chan error, 1)

	go func() {
		done <- g.shutdownComponents()
	}()

	// 等待关闭完成或超时
	select {
	case err := <-done:
		if err != nil {
			logger.Error("Error during component shutdown", zap.Error(err))
			return err
		}
		logger.Info("All components shut down successfully")
		return nil
	case <-ctx.Done():
		logger.Error("Shutdown timeout exceeded, forcing exit")
		return fmt.Errorf("shutdown timeout exceeded")
	}
}

// shutdownComponents 按顺序关闭所有组件
func (g *Gateway) shutdownComponents() error {
	var lastErr error

	// 1. 停止健康检查
	if g.healthCheck != nil {
		logger.Info("Stopping health check")
		if err := g.healthCheck.Stop(); err != nil {
			logger.Error("Failed to stop health check", zap.Error(err))
			lastErr = err
		}
	}

	// 2. 停止 WebSocket 服务器（停止接受新连接）
	if g.wsServer != nil {
		logger.Info("Stopping WebSocket server")
		if err := g.wsServer.Stop(); err != nil {
			logger.Error("Failed to stop WebSocket server", zap.Error(err))
			lastErr = err
		}
	}

	// 3. 停止广播器
	if g.broadcaster != nil {
		logger.Info("Stopping broadcaster")
		// Broadcaster 没有显式的 Stop 方法，它会随着 CTP 连接关闭而停止
	}

	// 4. 停止订阅分发器（清理订阅状态）
	if g.dispatcher != nil {
		logger.Info("Cleaning up dispatcher")
		// Dispatcher 没有显式的 Stop 方法，状态会随着连接关闭而清理
	}

	// 5. 停止 CTP 连接管理器
	if g.ctpManager != nil {
		logger.Info("Stopping CTP connection manager")
		if err := g.ctpManager.Stop(); err != nil {
			logger.Error("Failed to stop CTP manager", zap.Error(err))
			lastErr = err
		}
	}

	// 6. 关闭 Redis 客户端
	if g.redisClient != nil {
		logger.Info("Closing Redis connection")
		if err := g.redisClient.Close(); err != nil {
			logger.Error("Failed to close Redis client", zap.Error(err))
			lastErr = err
		}
	}

	return lastErr
}

// WaitForShutdown 等待关闭信号
func (g *Gateway) WaitForShutdown() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigChan
	logger.Info("Received shutdown signal", zap.String("signal", sig.String()))
}

// printStartupSummary 打印启动摘要
func (g *Gateway) printStartupSummary() {
	logger.Info("=== Gateway Startup Summary ===")
	logger.Info("CTP Connections",
		zap.Int("total", g.ctpManager.GetConnectionCount()),
		zap.Int("available", g.ctpManager.GetAvailableConnectionCount()))

	// 打印每个连接的状态
	connections := g.ctpManager.GetAllConnections()
	for _, conn := range connections {
		status := conn.GetStatus()
		logger.Info("Connection status",
			zap.String("id", status["connection_id"].(string)),
			zap.String("status", status["status"].(string)),
			zap.Int("quality", status["quality"].(int)))
	}

	logger.Info("WebSocket Server",
		zap.Int("port", g.config.WebSocketPort),
		zap.Int("active_sessions", g.wsServer.GetSessionCount()))

	logger.Info("Redis",
		zap.Bool("connected", g.redisClient != nil))

	logger.Info("Load Balance Strategy",
		zap.String("strategy", g.config.LoadBalanceStrategy))

	logger.Info("Health Check",
		zap.String("endpoint", "http://localhost:8080/health"))

	logger.Info("=== Gateway Ready ===")
}

// parseLoadBalanceStrategy 解析负载均衡策略
func parseLoadBalanceStrategy(strategy string) dispatcher.LoadBalanceStrategy {
	switch strategy {
	case "round_robin":
		return dispatcher.StrategyRoundRobin
	case "least_connections":
		return dispatcher.StrategyLeastConnections
	case "connection_quality":
		return dispatcher.StrategyConnectionQuality
	case "hash_based":
		return dispatcher.StrategyHashBased
	default:
		logger.Warn("Unknown load balance strategy, using connection_quality",
			zap.String("strategy", strategy))
		return dispatcher.StrategyConnectionQuality
	}
}

// showConnectionStatus 显示连接状态（--status 模式）
func showConnectionStatus(cfg *config.Config) {
	fmt.Println("=== CTP Gateway Configuration ===")
	fmt.Printf("WebSocket Port: %d\n", cfg.WebSocketPort)
	fmt.Printf("Redis: %s:%d\n", cfg.RedisHost, cfg.RedisPort)
	fmt.Printf("Load Balance Strategy: %s\n", cfg.LoadBalanceStrategy)
	fmt.Printf("Health Check Interval: %d seconds\n", cfg.HealthCheckInterval)
	fmt.Printf("Auto Failover: %v\n", cfg.AutoFailover)
	fmt.Printf("Max Retry Count: %d\n", cfg.MaxRetryCount)
	fmt.Println()

	fmt.Println("=== Configured CTP Connections ===")
	fmt.Printf("Total Connections: %d\n", len(cfg.Connections))
	fmt.Println()

	enabledCount := 0
	for i, conn := range cfg.Connections {
		if conn.Enabled {
			enabledCount++
		}

		status := "DISABLED"
		if conn.Enabled {
			status = "ENABLED"
		}

		fmt.Printf("[%d] %s\n", i+1, conn.ConnectionID)
		fmt.Printf("    Status: %s\n", status)
		fmt.Printf("    Broker ID: %s\n", conn.BrokerID)
		fmt.Printf("    Front Address: %s\n", conn.FrontAddr)
		fmt.Printf("    Max Subscriptions: %d\n", conn.MaxSubscriptions)
		fmt.Printf("    Priority: %d\n", conn.Priority)
		fmt.Println()
	}

	fmt.Printf("Enabled Connections: %d\n", enabledCount)
	fmt.Printf("Disabled Connections: %d\n", len(cfg.Connections)-enabledCount)
}

// printHelp 打印帮助信息
func printHelp() {
	fmt.Println("QA CTP Market Data Gateway (Go version)")
	fmt.Printf("Version: %s\n\n", version)
	fmt.Println("Usage:")
	fmt.Println("  gateway [options]")
	fmt.Println()
	fmt.Println("Options:")
	fmt.Println("  --config <path>        配置文件路径 (默认: config/simnow_config.json)")
	fmt.Println("  --multi-ctp <path>     多 CTP 配置文件路径（覆盖 --config）")
	fmt.Println("  --strategy <strategy>  负载均衡策略")
	fmt.Println("                         可选值: round_robin, least_connections,")
	fmt.Println("                                connection_quality, hash_based")
	fmt.Println("  --status               显示连接状态并退出")
	fmt.Println("  --log-level <level>    日志级别 (debug, info, warn, error)")
	fmt.Println("  --help                 显示此帮助信息")
	fmt.Println()
	fmt.Println("Examples:")
	fmt.Println("  # 使用默认配置启动")
	fmt.Println("  gateway")
	fmt.Println()
	fmt.Println("  # 使用多 CTP 配置启动")
	fmt.Println("  gateway --multi-ctp config/multi_ctp_config.json")
	fmt.Println()
	fmt.Println("  # 指定负载均衡策略")
	fmt.Println("  gateway --strategy round_robin")
	fmt.Println()
	fmt.Println("  # 显示配置状态")
	fmt.Println("  gateway --status --config config/multi_ctp_config.json")
	fmt.Println()
	fmt.Println("  # 启用调试日志")
	fmt.Println("  gateway --log-level debug")
	fmt.Println()
	fmt.Println("Signals:")
	fmt.Println("  SIGINT, SIGTERM        优雅关闭网关")
	fmt.Println()
	fmt.Println("Health Check:")
	fmt.Println("  HTTP endpoint: http://localhost:8080/health")
	fmt.Println()
}
