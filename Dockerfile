# QuantAxis CTP Market Data Gateway - Go Version
# Multi-stage build for optimized production image

# ============================================
# Stage 1: Builder
# ============================================
FROM golang:1.21-alpine AS builder

LABEL maintainer="QuantAxis Team"
LABEL description="Multi-CTP Market Data Gateway - Go Implementation"

# Install build dependencies
RUN apk add --no-cache \
    gcc \
    g++ \
    make \
    musl-dev \
    linux-headers

WORKDIR /build

# Copy go mod files first for better caching
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build the application
# CGO is required for CTP library integration
RUN CGO_ENABLED=1 GOOS=linux go build -a -installsuffix cgo \
    -ldflags="-w -s" \
    -o gateway ./cmd/gateway

# ============================================
# Stage 2: Runtime
# ============================================
FROM alpine:latest

LABEL maintainer="QuantAxis Team"
LABEL version="1.0.0"
LABEL description="Multi-CTP Market Data Gateway with 90+ futures brokers support"

# Install runtime dependencies
RUN apk add --no-cache \
    ca-certificates \
    libstdc++ \
    libgcc \
    tzdata

# Set timezone
ENV TZ=Asia/Shanghai
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

# Create non-root user
RUN addgroup -g 1000 quantaxis && \
    adduser -D -u 1000 -G quantaxis quantaxis

# Create application directories
RUN mkdir -p /app/config /app/logs /app/ctpflow /app/libs && \
    chown -R quantaxis:quantaxis /app

WORKDIR /app

# Copy binary from builder
COPY --from=builder --chown=quantaxis:quantaxis /build/gateway .

# Copy CTP libraries
COPY --chown=quantaxis:quantaxis libs/*.so ./libs/

# Copy configuration files
COPY --chown=quantaxis:quantaxis config/*.json ./config/

# Set library path
ENV LD_LIBRARY_PATH=/app/libs:$LD_LIBRARY_PATH

# Switch to non-root user
USER quantaxis

# Expose WebSocket port
EXPOSE 7799

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD wget --no-verbose --tries=1 --spider http://localhost:7799/health || exit 1

# Default command
ENTRYPOINT ["./gateway"]
CMD ["--config", "config/multi_ctp_config.json"]
