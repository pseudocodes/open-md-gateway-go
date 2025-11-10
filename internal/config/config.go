package config

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/viper"
)

// Config 主配置结构
type Config struct {
	WebSocketPort       int                `mapstructure:"websocket_port"`
	RedisHost           string             `mapstructure:"redis_host"`
	RedisPort           int                `mapstructure:"redis_port"`
	LoadBalanceStrategy string             `mapstructure:"load_balance_strategy"`
	HealthCheckInterval int                `mapstructure:"health_check_interval"`
	MaintenanceInterval int                `mapstructure:"maintenance_interval"`
	MaxRetryCount       int                `mapstructure:"max_retry_count"`
	AutoFailover        bool               `mapstructure:"auto_failover"`
	Connections         []ConnectionConfig `mapstructure:"connections"`
}

// ConnectionConfig CTP 连接配置
type ConnectionConfig struct {
	ConnectionID     string `mapstructure:"connection_id"`
	FrontAddr        string `mapstructure:"front_addr"`
	BrokerID         string `mapstructure:"broker_id"`
	MaxSubscriptions int    `mapstructure:"max_subscriptions"`
	Priority         int    `mapstructure:"priority"`
	Enabled          bool   `mapstructure:"enabled"`
}

// LoadConfig 从指定路径加载配置文件
func LoadConfig(path string) (*Config, error) {
	v := viper.New()

	// 设置配置文件路径
	v.SetConfigFile(path)

	// 设置默认值
	setDefaults(v)

	// 读取配置文件
	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("failed to read config: %w", err)
	}

	// 解析到结构体
	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	// 验证配置
	if err := ValidateConfig(&cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// LoadConfigWithEnv 加载配置文件并支持环境变量覆盖
func LoadConfigWithEnv(path string) (*Config, error) {
	v := viper.New()

	v.SetConfigFile(path)

	// 允许环境变量覆盖
	v.SetEnvPrefix("QACTPMD")
	v.AutomaticEnv()

	// 设置默认值
	setDefaults(v)

	// 读取配置文件
	if err := v.ReadInConfig(); err != nil {
		// 如果文件不存在，尝试使用默认配置
		if os.IsNotExist(err) {
			return getDefaultConfig(), nil
		}
		return nil, fmt.Errorf("failed to read config: %w", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	if err := ValidateConfig(&cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// setDefaults 设置默认配置值
func setDefaults(v *viper.Viper) {
	v.SetDefault("websocket_port", 7799)
	v.SetDefault("redis_host", "127.0.0.1")
	v.SetDefault("redis_port", 6379)
	v.SetDefault("load_balance_strategy", "connection_quality")
	v.SetDefault("health_check_interval", 30)
	v.SetDefault("maintenance_interval", 60)
	v.SetDefault("max_retry_count", 3)
	v.SetDefault("auto_failover", true)
}

// getDefaultConfig 返回默认配置（用于 SimNow）
func getDefaultConfig() *Config {
	return &Config{
		WebSocketPort:       7799,
		RedisHost:           "127.0.0.1",
		RedisPort:           6379,
		LoadBalanceStrategy: "connection_quality",
		HealthCheckInterval: 30,
		MaintenanceInterval: 60,
		MaxRetryCount:       3,
		AutoFailover:        true,
		Connections: []ConnectionConfig{
			{
				ConnectionID:     "simnow",
				FrontAddr:        "tcp://180.168.146.187:10131",
				BrokerID:         "9999",
				MaxSubscriptions: 500,
				Priority:         1,
				Enabled:          true,
			},
		},
	}
}

// ValidateConfig 验证配置的有效性
func ValidateConfig(cfg *Config) error {
	if cfg.WebSocketPort < 1 || cfg.WebSocketPort > 65535 {
		return errors.New("invalid websocket_port: must be between 1 and 65535")
	}

	if cfg.RedisPort < 1 || cfg.RedisPort > 65535 {
		return errors.New("invalid redis_port: must be between 1 and 65535")
	}

	if cfg.RedisHost == "" {
		return errors.New("redis_host is required")
	}

	if len(cfg.Connections) == 0 {
		return errors.New("no connections configured")
	}

	// 验证负载均衡策略
	validStrategies := map[string]bool{
		"round_robin":        true,
		"least_connections":  true,
		"connection_quality": true,
		"hash_based":         true,
	}
	if !validStrategies[cfg.LoadBalanceStrategy] {
		return fmt.Errorf("invalid load_balance_strategy: %s", cfg.LoadBalanceStrategy)
	}

	// 验证每个连接配置
	connectionIDs := make(map[string]bool)
	for i, conn := range cfg.Connections {
		if conn.ConnectionID == "" {
			return fmt.Errorf("connection[%d]: connection_id is required", i)
		}

		// 检查重复的连接 ID
		if connectionIDs[conn.ConnectionID] {
			return fmt.Errorf("connection[%d]: duplicate connection_id: %s", i, conn.ConnectionID)
		}
		connectionIDs[conn.ConnectionID] = true

		if conn.FrontAddr == "" {
			return fmt.Errorf("connection[%d]: front_addr is required", i)
		}

		if conn.BrokerID == "" {
			return fmt.Errorf("connection[%d]: broker_id is required", i)
		}

		if conn.MaxSubscriptions < 0 {
			return fmt.Errorf("connection[%d]: max_subscriptions must be non-negative", i)
		}
	}

	if cfg.HealthCheckInterval < 1 {
		return errors.New("health_check_interval must be at least 1 second")
	}

	if cfg.MaxRetryCount < 0 {
		return errors.New("max_retry_count must be non-negative")
	}

	return nil
}
