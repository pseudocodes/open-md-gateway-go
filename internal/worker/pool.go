package worker

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"
)

// Task represents a unit of work to be executed by the worker pool
type Task func()

// Pool represents a fixed-size worker pool for executing tasks
// 限制并发 goroutine 数量，防止资源耗尽
type Pool struct {
	// 配置
	workerCount int         // worker 数量
	queueSize   int         // 任务队列大小
	logger      *zap.Logger // 日志记录器

	// 运行时状态
	taskQueue chan Task      // 任务队列
	wg        sync.WaitGroup // 等待所有 worker 完成
	ctx       context.Context
	cancel    context.CancelFunc

	// 统计信息
	mu             sync.RWMutex
	tasksSubmitted int64 // 提交的任务总数
	tasksCompleted int64 // 完成的任务总数
	tasksRejected  int64 // 被拒绝的任务数（队列满）
}

// PoolConfig 配置 worker 池
type PoolConfig struct {
	WorkerCount int         // worker 数量，默认为 CPU 核心数
	QueueSize   int         // 任务队列大小，默认为 1000
	Logger      *zap.Logger // 日志记录器
}

// DefaultPoolConfig 返回默认配置
func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		WorkerCount: 100,  // 默认 100 个 worker
		QueueSize:   1000, // 默认队列大小 1000
	}
}

// NewPool 创建新的 worker 池
func NewPool(config PoolConfig) *Pool {
	if config.WorkerCount <= 0 {
		config.WorkerCount = 100
	}
	if config.QueueSize <= 0 {
		config.QueueSize = 1000
	}
	if config.Logger == nil {
		config.Logger = zap.NewNop()
	}

	ctx, cancel := context.WithCancel(context.Background())

	pool := &Pool{
		workerCount: config.WorkerCount,
		queueSize:   config.QueueSize,
		logger:      config.Logger,
		taskQueue:   make(chan Task, config.QueueSize),
		ctx:         ctx,
		cancel:      cancel,
	}

	return pool
}

// Start 启动 worker 池
func (p *Pool) Start() {
	p.logger.Info("Starting worker pool",
		zap.Int("worker_count", p.workerCount),
		zap.Int("queue_size", p.queueSize))

	// 启动所有 worker
	for i := 0; i < p.workerCount; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}

	p.logger.Info("Worker pool started")
}

// worker 是单个 worker 的执行循环
func (p *Pool) worker(id int) {
	defer p.wg.Done()

	p.logger.Debug("Worker started", zap.Int("worker_id", id))

	for {
		select {
		case <-p.ctx.Done():
			p.logger.Debug("Worker stopping", zap.Int("worker_id", id))
			return
		case task, ok := <-p.taskQueue:
			if !ok {
				p.logger.Debug("Task queue closed, worker stopping", zap.Int("worker_id", id))
				return
			}

			// 执行任务
			p.executeTask(task, id)
		}
	}
}

// executeTask 执行单个任务，带有 panic 恢复
func (p *Pool) executeTask(task Task, workerID int) {
	defer func() {
		if r := recover(); r != nil {
			p.logger.Error("Task panicked",
				zap.Int("worker_id", workerID),
				zap.Any("panic", r),
				zap.Stack("stack"))
		}

		// 更新完成计数
		p.mu.Lock()
		p.tasksCompleted++
		p.mu.Unlock()
	}()

	// 执行任务
	task()
}

// Submit 提交任务到池中
// 如果队列已满，返回 false
func (p *Pool) Submit(task Task) bool {
	if task == nil {
		return false
	}

	// 更新提交计数
	p.mu.Lock()
	p.tasksSubmitted++
	p.mu.Unlock()

	select {
	case p.taskQueue <- task:
		return true
	default:
		// 队列已满，拒绝任务
		p.mu.Lock()
		p.tasksRejected++
		p.mu.Unlock()

		p.logger.Warn("Task queue full, task rejected",
			zap.Int64("tasks_submitted", p.tasksSubmitted),
			zap.Int64("tasks_rejected", p.tasksRejected))
		return false
	}
}

// SubmitWithTimeout 提交任务到池中，带超时
// 如果在超时时间内无法提交，返回 false
func (p *Pool) SubmitWithTimeout(task Task, timeout time.Duration) bool {
	if task == nil {
		return false
	}

	// 更新提交计数
	p.mu.Lock()
	p.tasksSubmitted++
	p.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case p.taskQueue <- task:
		return true
	case <-timer.C:
		// 超时
		p.mu.Lock()
		p.tasksRejected++
		p.mu.Unlock()

		p.logger.Warn("Task submission timeout",
			zap.Duration("timeout", timeout))
		return false
	case <-p.ctx.Done():
		// 池已关闭
		p.mu.Lock()
		p.tasksRejected++
		p.mu.Unlock()
		return false
	}
}

// Stop 停止 worker 池
// 等待所有正在执行的任务完成
func (p *Pool) Stop() {
	p.logger.Info("Stopping worker pool")

	// 取消上下文
	p.cancel()

	// 关闭任务队列
	close(p.taskQueue)

	// 等待所有 worker 完成
	p.wg.Wait()

	p.logger.Info("Worker pool stopped",
		zap.Int64("tasks_submitted", p.tasksSubmitted),
		zap.Int64("tasks_completed", p.tasksCompleted),
		zap.Int64("tasks_rejected", p.tasksRejected))
}

// StopWithTimeout 停止 worker 池，带超时
// 如果在超时时间内无法停止，强制返回
func (p *Pool) StopWithTimeout(timeout time.Duration) bool {
	p.logger.Info("Stopping worker pool with timeout",
		zap.Duration("timeout", timeout))

	// 取消上下文
	p.cancel()

	// 关闭任务队列
	close(p.taskQueue)

	// 等待所有 worker 完成或超时
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
		p.logger.Info("Worker pool stopped gracefully",
			zap.Int64("tasks_submitted", p.tasksSubmitted),
			zap.Int64("tasks_completed", p.tasksCompleted),
			zap.Int64("tasks_rejected", p.tasksRejected))
		return true
	case <-timer.C:
		p.logger.Warn("Worker pool stop timeout, forcing shutdown",
			zap.Duration("timeout", timeout))
		return false
	}
}

// Stats 返回池的统计信息
func (p *Pool) Stats() PoolStats {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return PoolStats{
		WorkerCount:    p.workerCount,
		QueueSize:      p.queueSize,
		QueueLength:    len(p.taskQueue),
		TasksSubmitted: p.tasksSubmitted,
		TasksCompleted: p.tasksCompleted,
		TasksRejected:  p.tasksRejected,
		TasksPending:   p.tasksSubmitted - p.tasksCompleted - p.tasksRejected,
	}
}

// PoolStats 池的统计信息
type PoolStats struct {
	WorkerCount    int   // worker 数量
	QueueSize      int   // 队列大小
	QueueLength    int   // 当前队列长度
	TasksSubmitted int64 // 提交的任务总数
	TasksCompleted int64 // 完成的任务总数
	TasksRejected  int64 // 被拒绝的任务数
	TasksPending   int64 // 待处理的任务数
}

// IsHealthy 检查池是否健康
// 如果拒绝率过高，返回 false
func (p *Pool) IsHealthy() bool {
	stats := p.Stats()

	if stats.TasksSubmitted == 0 {
		return true
	}

	// 如果拒绝率超过 10%，认为不健康
	rejectRate := float64(stats.TasksRejected) / float64(stats.TasksSubmitted)
	return rejectRate < 0.1
}

// QueueUtilization 返回队列使用率 (0.0 - 1.0)
func (p *Pool) QueueUtilization() float64 {
	stats := p.Stats()
	if stats.QueueSize == 0 {
		return 0.0
	}
	return float64(stats.QueueLength) / float64(stats.QueueSize)
}
