package dispatcher

import (
	"hash/fnv"
	"sync/atomic"

	"github.com/pseudocodes/open-md-gateway-go/internal/ctp"
)

// LoadBalanceStrategy 负载均衡策略
type LoadBalanceStrategy int

const (
	// StrategyRoundRobin 轮询策略
	StrategyRoundRobin LoadBalanceStrategy = iota
	// StrategyLeastConnections 最少连接策略
	StrategyLeastConnections
	// StrategyConnectionQuality 连接质量策略
	StrategyConnectionQuality
	// StrategyHashBased 基于哈希的策略
	StrategyHashBased
)

// String 返回负载均衡策略的字符串表示
func (s LoadBalanceStrategy) String() string {
	switch s {
	case StrategyRoundRobin:
		return "RoundRobin"
	case StrategyLeastConnections:
		return "LeastConnections"
	case StrategyConnectionQuality:
		return "ConnectionQuality"
	case StrategyHashBased:
		return "HashBased"
	default:
		return "Unknown"
	}
}

// ParseLoadBalanceStrategy 从字符串解析负载均衡策略
func ParseLoadBalanceStrategy(s string) LoadBalanceStrategy {
	switch s {
	case "round_robin", "RoundRobin":
		return StrategyRoundRobin
	case "least_connections", "LeastConnections":
		return StrategyLeastConnections
	case "connection_quality", "ConnectionQuality":
		return StrategyConnectionQuality
	case "hash_based", "HashBased":
		return StrategyHashBased
	default:
		return StrategyConnectionQuality // 默认策略
	}
}

// LoadBalancer 负载均衡器
type LoadBalancer struct {
	strategy          LoadBalanceStrategy
	roundRobinCounter uint64
}

// NewLoadBalancer 创建新的负载均衡器
func NewLoadBalancer(strategy LoadBalanceStrategy) *LoadBalancer {
	return &LoadBalancer{
		strategy:          strategy,
		roundRobinCounter: 0,
	}
}

// SelectConnection 根据策略选择连接
func (lb *LoadBalancer) SelectConnection(connections []*ctp.Connection, instrumentID string) *ctp.Connection {
	if len(connections) == 0 {
		return nil
	}

	switch lb.strategy {
	case StrategyRoundRobin:
		return lb.selectRoundRobin(connections)
	case StrategyLeastConnections:
		return lb.selectLeastConnections(connections)
	case StrategyConnectionQuality:
		return lb.selectByQuality(connections)
	case StrategyHashBased:
		return lb.selectByHash(connections, instrumentID)
	default:
		return lb.selectByQuality(connections)
	}
}

// selectRoundRobin 轮询选择连接
func (lb *LoadBalancer) selectRoundRobin(connections []*ctp.Connection) *ctp.Connection {
	if len(connections) == 0 {
		return nil
	}

	// 原子递增计数器
	counter := atomic.AddUint64(&lb.roundRobinCounter, 1)

	// 使用模运算选择连接
	index := int(counter-1) % len(connections)

	return connections[index]
}

// selectLeastConnections 选择订阅数最少的连接
func (lb *LoadBalancer) selectLeastConnections(connections []*ctp.Connection) *ctp.Connection {
	if len(connections) == 0 {
		return nil
	}

	var selected *ctp.Connection
	minSubscriptions := -1

	for _, conn := range connections {
		subCount := conn.GetSubscriptionCount()

		// 检查是否达到最大订阅数
		if conn.Config.MaxSubscriptions > 0 && subCount >= conn.Config.MaxSubscriptions {
			continue
		}

		if minSubscriptions == -1 || subCount < minSubscriptions {
			minSubscriptions = subCount
			selected = conn
		}
	}

	return selected
}

// selectByQuality 选择质量分数最高的连接
func (lb *LoadBalancer) selectByQuality(connections []*ctp.Connection) *ctp.Connection {
	if len(connections) == 0 {
		return nil
	}

	var selected *ctp.Connection
	maxQuality := -1

	for _, conn := range connections {
		// 使用公开的方法获取状态信息
		status := conn.GetStatus()
		quality := status["quality"].(int)
		subCount := status["subscriptions"].(int)
		maxSubs := status["max_subscriptions"].(int)

		// 检查是否达到最大订阅数
		if maxSubs > 0 && subCount >= maxSubs {
			continue
		}

		// 选择质量最高的连接
		if quality > maxQuality {
			maxQuality = quality
			selected = conn
		} else if quality == maxQuality && selected != nil {
			// 如果质量相同，选择订阅数较少的
			selectedSubCount := selected.GetSubscriptionCount()
			if subCount < selectedSubCount {
				selected = conn
			}
		}
	}

	return selected
}

// selectByHash 基于合约 ID 哈希选择连接
func (lb *LoadBalancer) selectByHash(connections []*ctp.Connection, instrumentID string) *ctp.Connection {
	if len(connections) == 0 {
		return nil
	}

	// 计算合约 ID 的哈希值
	hash := lb.hashString(instrumentID)

	// 使用哈希值选择连接
	index := int(hash) % len(connections)

	selected := connections[index]

	// 检查选中的连接是否可用
	if selected.IsAvailable() {
		subCount := selected.GetSubscriptionCount()
		maxSubs := selected.Config.MaxSubscriptions

		// 如果未达到最大订阅数，返回此连接
		if maxSubs == 0 || subCount < maxSubs {
			return selected
		}
	}

	// 如果选中的连接不可用或已满，尝试找到下一个可用连接
	for i := 1; i < len(connections); i++ {
		nextIndex := (index + i) % len(connections)
		conn := connections[nextIndex]

		if conn.IsAvailable() {
			subCount := conn.GetSubscriptionCount()
			maxSubs := conn.Config.MaxSubscriptions

			if maxSubs == 0 || subCount < maxSubs {
				return conn
			}
		}
	}

	// 如果所有连接都不可用，返回 nil
	return nil
}

// hashString 计算字符串的哈希值
func (lb *LoadBalancer) hashString(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}

// SetStrategy 设置负载均衡策略
func (lb *LoadBalancer) SetStrategy(strategy LoadBalanceStrategy) {
	lb.strategy = strategy
}

// GetStrategy 获取当前负载均衡策略
func (lb *LoadBalancer) GetStrategy() LoadBalanceStrategy {
	return lb.strategy
}

// ResetRoundRobinCounter 重置轮询计数器
func (lb *LoadBalancer) ResetRoundRobinCounter() {
	atomic.StoreUint64(&lb.roundRobinCounter, 0)
}
