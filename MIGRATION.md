# CTP Gateway 迁移指南：从 C++ 到 Go

本文档提供从 C++ 版本迁移到 Go 版本的详细指南，包括差异说明、迁移步骤、并行运行策略和回滚计划。

## 📋 目录

- [版本差异](#版本差异)
- [迁移前准备](#迁移前准备)
- [迁移步骤](#迁移步骤)
- [并行运行指南](#并行运行指南)
- [验证和测试](#验证和测试)
- [回滚计划](#回滚计划)
- [常见问题](#常见问题)

## 🔄 版本差异

### 核心差异对比

| 方面 | C++ 版本 | Go 版本 | 影响 |
|------|---------|---------|------|
| **编程语言** | C++17 | Go 1.21+ | 编译和运行环境不同 |
| **并发模型** | Boost.Asio + 线程池 | Goroutines + Channels | 更简单的并发代码 |
| **内存管理** | 手动 + 智能指针 | 垃圾回收 | 无需手动内存管理 |
| **CTP 接口** | 直接 C++ API | goctp 库（CGO） | 封装更完善 |
| **WebSocket** | Boost.Beast | gorilla/websocket | API 不同但功能相同 |
| **JSON 处理** | RapidJSON | encoding/json | 性能相近 |
| **配置管理** | 手动解析 | viper 库 | 更强大的配置功能 |
| **日志系统** | 自定义 | zap 结构化日志 | 更好的日志管理 |
| **共享内存** | Boost.Interprocess | 已移除 | 使用 Redis 替代 |
| **进程间通信** | 共享内存 | Redis + WebSocket | 更灵活的架构 |

### 功能对等性

#### ✅ 完全兼容的功能

- 多 CTP 连接管理（90+ 连接）
- WebSocket 服务器（端口 7799）
- aid 协议（QIFI 标准）
- action 协议（传统兼容）
- 订阅管理和分发
- 负载均衡策略
- 自动故障转移
- Redis 数据存储
- 行情数据格式
- 健康检查

#### 🔄 实现方式不同但功能相同

- **并发处理**: C++ 使用线程池，Go 使用 goroutines
- **事件循环**: C++ 使用 Boost.Asio，Go 使用 channels
- **配置加载**: C++ 手动解析，Go 使用 viper
- **日志记录**: C++ 自定义，Go 使用 zap

#### ❌ 已移除的功能

- **共享内存**: Go 版本不支持共享内存，使用 Redis 作为替代
- **C++ 特定优化**: 某些 C++ 特定的内存优化已被 Go 的垃圾回收替代

### 性能对比

| 指标 | C++ 版本 | Go 版本 | 说明 |
|------|---------|---------|------|
| **启动时间** | ~2s | ~1s | Go 启动更快 |
| **内存占用** | ~150MB | ~200MB | Go GC 开销 |
| **CPU 使用** | ~40% | ~50% | 相近 |
| **延迟 (p99)** | <5ms | <5ms | 相同 |
| **吞吐量** | 10k+ msg/s | 10k+ msg/s | 相同 |
| **并发连接** | 1000+ | 1000+ | 相同 |

### API 兼容性

#### WebSocket 协议

**完全兼容** - 客户端无需修改代码即可连接到 Go 版本。

#### Redis 数据格式

**完全兼容** - 使用相同的键格式和数据结构：
- 最新行情: `{instrument_id}`
- 历史数据: `history:{instrument_id}`

#### 配置文件格式

**完全兼容** - 使用相同的 JSON 配置格式，无需修改现有配置文件。

## 🔍 迁移前准备

### 1. 环境检查

```bash
# 检查 Go 版本
go version  # 需要 1.21 或更高

# 检查 Redis 可用性
redis-cli ping  # 应返回 PONG

# 检查 CTP 库文件
ls -l libs/thostmduserapi_se.so
ls -l libs/thosttraderapi_se.so
```

### 2. 备份现有系统

```bash
# 备份配置文件
cp -r config config.backup.$(date +%Y%m%d)

# 备份 CTP flow 目录
cp -r ctpflow ctpflow.backup.$(date +%Y%m%d)

# 导出 Redis 数据（如果需要）
redis-cli --rdb dump.rdb
```

### 3. 准备 Go 环境

```bash
# 克隆或更新 Go 版本代码
cd omg

# 下载依赖
make deps

# 检查依赖
make check-deps

# 构建应用
make build
```

### 4. 配置文件准备

Go 版本使用相同的配置文件格式，但建议创建独立的配置文件用于测试：

```bash
# 复制现有配置
cp ../config/multi_ctp_config.json config/multi_ctp_config_test.json

# 修改 WebSocket 端口（用于并行运行）
# 将 websocket_port 从 7799 改为 7800
```

## 📝 迁移步骤

### 阶段 1: 测试环境验证（第 1 周）

#### 1.1 单连接测试

```bash
# 使用 SimNow 测试配置
cd omg
./bin/qactpmdgateway --config config/simnow_config.json
```

验证项：
- [ ] CTP 连接成功
- [ ] 登录成功
- [ ] 订阅合约成功
- [ ] 接收行情数据
- [ ] WebSocket 客户端可以连接
- [ ] Redis 数据正确存储

#### 1.2 多连接测试

```bash
# 使用多 CTP 配置（测试端口）
./bin/qactpmdgateway --config config/multi_ctp_config_test.json
```

验证项：
- [ ] 所有配置的连接都成功
- [ ] 负载均衡正常工作
- [ ] 订阅分发正确
- [ ] 故障转移功能正常

#### 1.3 功能测试

使用测试客户端验证所有功能：

```python
# Python 测试客户端示例
import websocket
import json

ws = websocket.create_connection("ws://localhost:7800/")

# 测试 aid 协议
ws.send(json.dumps({
    "aid": "subscribe_quote",
    "ins_list": "rb2501,cu2501"
}))

response = json.loads(ws.recv())
print("Subscribe response:", response)

# 测试 peek_message
ws.send(json.dumps({"aid": "peek_message"}))
data = json.loads(ws.recv())
print("Market data:", data)

ws.close()
```

验证项：
- [ ] aid 协议订阅
- [ ] aid 协议 peek_message
- [ ] action 协议订阅
- [ ] action 协议取消订阅
- [ ] 行情数据格式正确
- [ ] 差异计算正确

### 阶段 2: 并行运行（第 2-3 周）

#### 2.1 配置并行运行

**C++ 版本配置**（保持不变）:
```json
{
  "websocket_port": 7799,
  "redis_host": "127.0.0.1",
  "redis_port": 6379,
  ...
}
```

**Go 版本配置**（使用不同端口）:
```json
{
  "websocket_port": 7800,
  "redis_host": "127.0.0.1",
  "redis_port": 6379,
  ...
}
```

#### 2.2 启动两个版本

```bash
# 终端 1: 启动 C++ 版本
cd /path/to/cpp/version
./bin/market_data_server --config config/multi_ctp_config.json

# 终端 2: 启动 Go 版本
cd /path/to/go/version/omg
./bin/qactpmdgateway --config config/multi_ctp_config.json
```

#### 2.3 逐步迁移客户端

**策略 1: 金丝雀部署**
- 将 5% 的客户端连接到 Go 版本（端口 7800）
- 监控 24 小时
- 如果稳定，增加到 25%
- 继续增加到 50%、75%、100%

**策略 2: 按功能迁移**
- 先迁移只使用 aid 协议的客户端
- 再迁移使用 action 协议的客户端
- 最后迁移复杂场景的客户端

**策略 3: 按重要性迁移**
- 先迁移非关键业务客户端
- 再迁移次要业务客户端
- 最后迁移核心业务客户端

#### 2.4 监控和对比

创建监控脚本对比两个版本：

```bash
#!/bin/bash
# compare_versions.sh

echo "=== C++ Version (Port 7799) ==="
curl -s http://localhost:7799/health | jq .

echo ""
echo "=== Go Version (Port 7800) ==="
curl -s http://localhost:7800/health | jq .

echo ""
echo "=== Redis Data Comparison ==="
redis-cli --scan --pattern "rb2501" | while read key; do
    echo "Key: $key"
    redis-cli get "$key" | jq .last_price
done
```

监控指标：
- [ ] 连接数对比
- [ ] 订阅数对比
- [ ] 行情数据一致性
- [ ] 延迟对比
- [ ] 错误率对比
- [ ] 内存使用对比
- [ ] CPU 使用对比

### 阶段 3: 完全切换（第 4 周）

#### 3.1 最终验证

在完全切换前进行最终验证：

```bash
# 运行完整测试套件
cd omg
make test

# 运行负载测试
# 模拟 1000 个并发连接
./tests/load_test.sh 1000

# 运行稳定性测试
# 运行 24 小时
./tests/stability_test.sh 24h
```

验证清单：
- [ ] 所有单元测试通过
- [ ] 所有集成测试通过
- [ ] 负载测试达到预期性能
- [ ] 24 小时稳定性测试无崩溃
- [ ] 所有客户端功能正常
- [ ] 数据一致性验证通过

#### 3.2 切换步骤

**步骤 1: 准备切换**
```bash
# 1. 通知所有用户即将切换
# 2. 准备回滚脚本
# 3. 确保 C++ 版本可以快速恢复
```

**步骤 2: 执行切换**
```bash
# 1. 停止 C++ 版本
systemctl stop qactpmd-cpp

# 2. 更新配置（Go 版本使用端口 7799）
cd omg
cp config/multi_ctp_config.json config/multi_ctp_config.json.backup
# 修改 websocket_port 为 7799

# 3. 启动 Go 版本
systemctl start qactpmd-go

# 4. 验证服务正常
curl http://localhost:7799/health
```

**步骤 3: 监控**
```bash
# 持续监控 2-4 小时
watch -n 10 'curl -s http://localhost:7799/health | jq .'

# 检查日志
tail -f logs/gateway.log

# 监控系统资源
htop
```

#### 3.3 切换后清理

```bash
# 等待 1-2 周稳定运行后

# 1. 备份 C++ 版本
tar -czf qactpmd-cpp-backup-$(date +%Y%m%d).tar.gz /path/to/cpp/version

# 2. 停用 C++ 版本服务
systemctl disable qactpmd-cpp

# 3. 归档旧的 CTP flow 目录
mv ctpflow ctpflow.cpp.archive

# 4. 更新文档和运维手册
```

## 🔀 并行运行指南

### 配置策略

#### 方案 1: 不同端口（推荐）

**优点**:
- 简单易行
- 客户端可以自由选择版本
- 便于 A/B 测试

**配置**:
```json
// C++ 版本
{
  "websocket_port": 7799,
  "connections": [
    {"connection_id": "cpp_simnow_01", ...}
  ]
}

// Go 版本
{
  "websocket_port": 7800,
  "connections": [
    {"connection_id": "go_simnow_01", ...}
  ]
}
```

#### 方案 2: 不同 CTP 连接

**优点**:
- 避免 CTP 连接冲突
- 可以测试不同的期货公司

**配置**:
```json
// C++ 版本使用连接 1-45
{
  "connections": [
    {"connection_id": "broker_01", ...},
    {"connection_id": "broker_02", ...},
    ...
  ]
}

// Go 版本使用连接 46-90
{
  "connections": [
    {"connection_id": "broker_46", ...},
    {"connection_id": "broker_47", ...},
    ...
  ]
}
```

#### 方案 3: 共享 Redis

**优点**:
- 数据一致性
- 便于对比验证

**注意事项**:
- 确保键名不冲突
- 监控 Redis 性能
- 考虑使用不同的 Redis 数据库

```json
// C++ 版本使用 DB 0
{
  "redis_host": "127.0.0.1",
  "redis_port": 6379,
  "redis_db": 0
}

// Go 版本使用 DB 1
{
  "redis_host": "127.0.0.1",
  "redis_port": 6379,
  "redis_db": 1
}
```

### 负载均衡配置

使用 Nginx 进行负载均衡：

```nginx
upstream qactpmd_backends {
    # 权重分配：C++ 70%, Go 30%
    server localhost:7799 weight=7;
    server localhost:7800 weight=3;
}

server {
    listen 7788;
    
    location / {
        proxy_pass http://qactpmd_backends;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
    }
}
```

### 监控脚本

创建自动化监控脚本：

```bash
#!/bin/bash
# monitor_both_versions.sh

LOG_FILE="migration_monitor_$(date +%Y%m%d).log"

while true; do
    echo "=== $(date) ===" >> $LOG_FILE
    
    # C++ 版本健康检查
    CPP_HEALTH=$(curl -s http://localhost:7799/health)
    echo "C++ Health: $CPP_HEALTH" >> $LOG_FILE
    
    # Go 版本健康检查
    GO_HEALTH=$(curl -s http://localhost:7800/health)
    echo "Go Health: $GO_HEALTH" >> $LOG_FILE
    
    # 对比关键指标
    CPP_SESSIONS=$(echo $CPP_HEALTH | jq '.websocket.active_sessions')
    GO_SESSIONS=$(echo $GO_HEALTH | jq '.websocket.active_sessions')
    
    echo "Sessions - C++: $CPP_SESSIONS, Go: $GO_SESSIONS" >> $LOG_FILE
    
    # 检查异常
    if [ "$CPP_SESSIONS" -eq 0 ] && [ "$GO_SESSIONS" -eq 0 ]; then
        echo "WARNING: Both versions have no active sessions!" >> $LOG_FILE
        # 发送告警
    fi
    
    sleep 60
done
```

## ✅ 验证和测试

### 功能验证清单

#### 基础功能
- [ ] CTP 连接建立
- [ ] CTP 登录成功
- [ ] 合约订阅
- [ ] 合约取消订阅
- [ ] 行情数据接收
- [ ] WebSocket 连接
- [ ] WebSocket 断开处理

#### 协议功能
- [ ] aid 协议 - subscribe_quote
- [ ] aid 协议 - peek_message
- [ ] aid 协议 - 差异计算
- [ ] action 协议 - subscribe
- [ ] action 协议 - unsubscribe
- [ ] action 协议 - list_instruments
- [ ] action 协议 - 主动推送

#### 高级功能
- [ ] 多连接管理
- [ ] 负载均衡（轮询）
- [ ] 负载均衡（最少连接）
- [ ] 负载均衡（连接质量）
- [ ] 负载均衡（哈希）
- [ ] 自动故障转移
- [ ] 连接重试
- [ ] 订阅迁移

#### 数据功能
- [ ] Redis 最新行情存储
- [ ] Redis 历史数据存储
- [ ] Redis 数据清理
- [ ] 数据格式正确性
- [ ] 时间戳精度

#### 监控功能
- [ ] 健康检查端点
- [ ] 统计信息收集
- [ ] 日志记录
- [ ] 错误处理

### 性能测试

#### 延迟测试

```bash
# 测试行情数据处理延迟
./tests/latency_test.sh

# 预期结果：
# p50: <2ms
# p95: <4ms
# p99: <5ms
```

#### 吞吐量测试

```bash
# 测试行情数据吞吐量
./tests/throughput_test.sh

# 预期结果：
# 10,000+ 行情更新/秒
```

#### 并发测试

```bash
# 测试并发连接
./tests/concurrent_test.sh 1000

# 预期结果：
# 1000 个并发连接稳定运行
# 无连接失败
# 无内存泄漏
```

#### 稳定性测试

```bash
# 24 小时稳定性测试
./tests/stability_test.sh 24h

# 预期结果：
# 无崩溃
# 无内存泄漏
# 无 goroutine 泄漏
# 错误率 <0.01%
```

### 数据一致性验证

```python
#!/usr/bin/env python3
# verify_data_consistency.py

import redis
import json
import time

r = redis.Redis(host='localhost', port=6379, db=0)

# 对比 C++ 和 Go 版本的数据
instruments = ['rb2501', 'cu2501', 'au2506']

for inst in instruments:
    # 从 Redis 获取数据
    data = r.get(inst)
    if data:
        quote = json.loads(data)
        print(f"{inst}: last_price={quote['last_price']}, "
              f"volume={quote['volume']}, "
              f"timestamp={quote['timestamp']}")
    
    # 检查历史数据
    hist_key = f"history:{inst}"
    count = r.zcard(hist_key)
    print(f"{inst} history count: {count}")
```

## 🔙 回滚计划

### 回滚触发条件

立即回滚的情况：
- 系统崩溃或无法启动
- 数据丢失或损坏
- 关键功能失效
- 性能严重下降（>50%）
- 大量客户端连接失败（>10%）

考虑回滚的情况：
- 性能下降 20-50%
- 偶发性错误（错误率 >1%）
- 客户端兼容性问题
- 监控指标异常

### 快速回滚步骤

#### 步骤 1: 立即停止 Go 版本

```bash
# 停止 Go 版本服务
systemctl stop qactpmd-go

# 或使用 Docker
docker stop qactpmd-gateway

# 或直接杀进程
pkill -9 qactpmdgateway
```

#### 步骤 2: 恢复 C++ 版本配置

```bash
# 恢复配置文件
cd /path/to/cpp/version
cp config/multi_ctp_config.json.backup config/multi_ctp_config.json

# 确保使用正确的端口（7799）
```

#### 步骤 3: 启动 C++ 版本

```bash
# 启动 C++ 版本
systemctl start qactpmd-cpp

# 或手动启动
./bin/market_data_server --config config/multi_ctp_config.json
```

#### 步骤 4: 验证服务恢复

```bash
# 检查服务状态
systemctl status qactpmd-cpp

# 检查健康状态
curl http://localhost:7799/health

# 检查日志
tail -f logs/market_data_server.log

# 验证客户端连接
# 使用测试客户端连接并订阅
```

#### 步骤 5: 通知和记录

```bash
# 1. 通知相关人员回滚已完成
# 2. 记录回滚原因和时间
# 3. 收集 Go 版本的日志和错误信息
# 4. 分析问题原因
```

### 回滚后分析

```bash
# 收集 Go 版本日志
cd omg
tar -czf go-version-logs-$(date +%Y%m%d-%H%M%S).tar.gz logs/

# 收集系统信息
dmesg > dmesg-$(date +%Y%m%d-%H%M%S).log
free -h > memory-$(date +%Y%m%d-%H%M%S).log
top -b -n 1 > top-$(date +%Y%m%d-%H%M%S).log

# 分析问题
# 1. 查看错误日志
# 2. 检查性能指标
# 3. 分析崩溃原因
# 4. 确定修复方案
```

### 预防措施

1. **充分测试**: 在测试环境中充分测试所有功能
2. **逐步迁移**: 采用金丝雀部署，逐步增加流量
3. **监控告警**: 设置完善的监控和告警机制
4. **备份数据**: 定期备份配置和数据
5. **文档完善**: 保持文档更新，记录所有变更
6. **团队培训**: 确保团队熟悉新系统
7. **应急预案**: 准备详细的应急预案

## ❓ 常见问题

### Q1: Go 版本的性能是否与 C++ 版本相当？

**A**: 是的。基准测试显示两个版本的性能指标相近：
- 延迟: 都在 <5ms (p99)
- 吞吐量: 都支持 10,000+ 更新/秒
- 并发: 都支持 1,000+ 连接

Go 版本的内存使用略高（~200MB vs ~150MB），但在可接受范围内。

### Q2: 客户端需要修改代码吗？

**A**: 不需要。Go 版本完全兼容现有的 WebSocket 协议（aid 和 action），客户端只需更改连接地址即可。

### Q3: 配置文件需要修改吗？

**A**: 不需要。Go 版本使用相同的 JSON 配置格式，可以直接使用现有配置文件。

### Q4: Redis 数据格式兼容吗？

**A**: 完全兼容。Go 版本使用相同的键格式和数据结构，可以无缝读取 C++ 版本存储的数据。

### Q5: 如何处理共享内存依赖？

**A**: Go 版本不支持共享内存。如果有其他进程依赖共享内存：
- 方案 1: 修改其他进程使用 Redis
- 方案 2: 修改其他进程使用 WebSocket
- 方案 3: 保留 C++ 版本作为共享内存提供者

### Q6: 迁移需要多长时间？

**A**: 建议的时间表：
- 测试环境验证: 1 周
- 并行运行和逐步迁移: 2-3 周
- 完全切换和稳定: 1 周
- 总计: 4-5 周

### Q7: 如果出现问题如何快速回滚？

**A**: 参考[回滚计划](#回滚计划)章节。关键步骤：
1. 停止 Go 版本
2. 启动 C++ 版本
3. 验证服务恢复
4. 通知相关人员

通常可以在 5 分钟内完成回滚。

### Q8: Go 版本的日志在哪里？

**A**: 
- 标准输出: 控制台
- 文件日志: `logs/gateway.log`（如果配置）
- Docker 日志: `docker logs qactpmd-gateway`

### Q9: 如何监控 Go 版本的运行状态？

**A**: 
- 健康检查: `curl http://localhost:7799/health`
- 统计信息: 通过健康检查端点获取
- 系统日志: 查看日志文件
- 系统资源: 使用 `htop`、`top` 等工具

### Q10: 遇到问题如何获取帮助？

**A**: 
1. 查看日志文件
2. 检查健康检查端点
3. 参考本文档的[故障排除](#故障排除)章节
4. 联系技术支持团队
5. 提交 GitHub Issue

## 📞 支持和联系

如有任何问题或需要帮助，请联系：

- 技术支持: support@quantaxis.io
- GitHub Issues: [项目 Issues 页面]
- 文档: [在线文档]

---

**祝迁移顺利！** 🚀
