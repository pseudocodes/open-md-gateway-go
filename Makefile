.PHONY: build test run clean fmt lint docker-build docker-run bench coverage deps check-deps install-tools

# 项目名称
BINARY_NAME=gateway
DOCKER_IMAGE=goctpmdgateway
VERSION?=latest

# Go 参数
GOCMD=go
GOBUILD=$(GOCMD) build
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod
GOFMT=$(GOCMD) fmt

# 构建标志
BUILD_FLAGS=-ldflags="-w -s -X main.Version=$(VERSION) -X main.BuildTime=$(shell date -u '+%Y-%m-%d_%H:%M:%S')"
CGO_ENABLED=1

# 检查依赖
check-deps:
	@echo "Checking dependencies..."
	@which go > /dev/null || (echo "Go is not installed. Please install Go 1.21 or later." && exit 1)
	@echo "✓ Go is installed: $(shell go version)"
# 	@test -f libs/thostmduserapi_se.so || (echo "✗ CTP library not found: libs/thostmduserapi_se.so" && exit 1)
# 	@test -f libs/thosttraderapi_se.so || (echo "✗ CTP library not found: libs/thosttraderapi_se.so" && exit 1)
	@echo "✓ CTP libraries found"

# 安装开发工具
install-tools:
	@echo "Installing development tools..."
	@which golangci-lint > /dev/null || go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	@which gocov > /dev/null || go install github.com/axw/gocov/gocov@latest
	@echo "✓ Development tools installed"

# 构建目标
build: check-deps
	@echo "Building $(BINARY_NAME)..."
	CGO_ENABLED=$(CGO_ENABLED) $(GOBUILD) $(BUILD_FLAGS) -o bin/$(BINARY_NAME) -v ./cmd/gateway
	@echo "✓ Build complete: bin/$(BINARY_NAME)"

# 运行测试
test:
	@echo "Running tests..."
	CGO_ENABLED=$(CGO_ENABLED) $(GOTEST) -v -race -coverprofile=coverage.out ./...
	@echo "✓ Tests complete"

# 运行应用
run: build
	@echo "Running $(BINARY_NAME)..."
	@export LD_LIBRARY_PATH=$$LD_LIBRARY_PATH:$(PWD)/libs && ./bin/$(BINARY_NAME) --config config/simnow_config.json

# 运行应用（多CTP配置）
run-multi: build
	@echo "Running $(BINARY_NAME) with multi-CTP config..."
	@export LD_LIBRARY_PATH=$$LD_LIBRARY_PATH:$(PWD)/libs && ./bin/$(BINARY_NAME) --config config/multi_ctp_config.json

# 清理构建文件
clean:
	@echo "Cleaning..."
	$(GOCLEAN)
	rm -rf bin/
	rm -rf ctpflow/
	rm -f coverage.out coverage.html
	@echo "✓ Clean complete"

# 格式化代码
fmt:
	@echo "Formatting code..."
	$(GOFMT) ./...

# 代码检查
lint:
	@echo "Running linter..."
	@which golangci-lint > /dev/null || (echo "golangci-lint not installed. Install with: go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest" && exit 1)
	golangci-lint run ./...

# 性能测试
bench:
	@echo "Running benchmarks..."
	$(GOTEST) -bench=. -benchmem ./...

# 测试覆盖率
coverage: test
	@echo "Generating coverage report..."
	$(GOCMD) tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report generated: coverage.html"

# 下载依赖
deps:
	@echo "Downloading dependencies..."
	$(GOMOD) download
	$(GOMOD) tidy

# Docker 构建
docker-build:
	@echo "Building Docker image $(DOCKER_IMAGE):$(VERSION)..."
	docker build -t $(DOCKER_IMAGE):$(VERSION) -t $(DOCKER_IMAGE):latest .
	@echo "✓ Docker image built: $(DOCKER_IMAGE):$(VERSION)"

# Docker 运行
docker-run:
	@echo "Running Docker container..."
	docker run -d \
		--name qactpmd-gateway \
		-p 7799:7799 \
		-v $(PWD)/config:/app/config \
		-v $(PWD)/ctpflow:/app/ctpflow \
		-v $(PWD)/logs:/app/logs \
		--restart unless-stopped \
		$(DOCKER_IMAGE):$(VERSION)
	@echo "✓ Container started: qactpmd-gateway"
	@echo "  WebSocket: ws://localhost:7799"
	@echo "  Logs: docker logs -f qactpmd-gateway"

# Docker 停止
docker-stop:
	@echo "Stopping Docker container..."
	docker stop qactpmd-gateway || true
	docker rm qactpmd-gateway || true
	@echo "✓ Container stopped"

# Docker 日志
docker-logs:
	docker logs -f qactpmd-gateway

# Docker 清理
docker-clean: docker-stop
	@echo "Cleaning Docker images..."
	docker rmi $(DOCKER_IMAGE):$(VERSION) || true
	docker rmi $(DOCKER_IMAGE):latest || true
	@echo "✓ Docker images removed"

# 全面测试（格式化、检查、测试）
all-tests: fmt lint test
	@echo "✓ All tests passed"

# 快速构建和运行
dev: fmt build run

# 帮助信息
help:
	@echo "QuantAxis CTP Gateway - Go Version"
	@echo "=================================="
	@echo ""
	@echo "Available targets:"
	@echo "  build          - Build the application"
	@echo "  test           - Run tests with race detection"
	@echo "  run            - Build and run with SimNow config"
	@echo "  run-multi      - Build and run with multi-CTP config"
	@echo "  clean          - Clean build artifacts"
	@echo "  fmt            - Format code"
	@echo "  lint           - Run linter"
	@echo "  bench          - Run benchmarks"
	@echo "  coverage       - Generate test coverage report"
	@echo "  deps           - Download and tidy dependencies"
	@echo "  check-deps     - Check required dependencies"
	@echo "  install-tools  - Install development tools"
	@echo "  docker-build   - Build Docker image"
	@echo "  docker-run     - Run Docker container"
	@echo "  docker-stop    - Stop Docker container"
	@echo "  docker-logs    - View Docker container logs"
	@echo "  docker-clean   - Remove Docker images"
	@echo "  all-tests      - Run fmt, lint, and test"
	@echo "  dev            - Quick development cycle (fmt + build + run)"
	@echo "  help           - Show this help message"
	@echo ""
	@echo "Environment variables:"
	@echo "  VERSION        - Version tag for Docker image (default: latest)"
	@echo ""
	@echo "Examples:"
	@echo "  make build"
	@echo "  make test"
	@echo "  make docker-build VERSION=v1.0.0"
	@echo "  make docker-run VERSION=v1.0.0"
