package health

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pseudocodes/open-md-gateway-go/internal/stats"
)

func TestHealthChecker_GetStatus(t *testing.T) {
	// Initialize stats
	stats.Init()

	// Create health checker with nil dependencies (for basic testing)
	checker := NewHealthChecker(nil, nil, nil)

	// Get status
	status := checker.GetStatus()

	// Verify basic fields
	if status.Status == "" {
		t.Error("Expected status to be set")
	}

	if status.Timestamp == "" {
		t.Error("Expected timestamp to be set")
	}

	if status.Uptime == "" {
		t.Error("Expected uptime to be set")
	}

	if status.Statistics == nil {
		t.Error("Expected statistics to be set")
	}
}

func TestHealthChecker_ServeHTTP(t *testing.T) {
	// Initialize stats
	stats.Init()

	// Create health checker
	checker := NewHealthChecker(nil, nil, nil)

	// Create test request
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()

	// Serve request
	checker.ServeHTTP(w, req)

	// Check response
	if w.Code != http.StatusOK && w.Code != http.StatusServiceUnavailable {
		t.Errorf("Expected status code 200 or 503, got %d", w.Code)
	}

	// Check content type
	contentType := w.Header().Get("Content-Type")
	if contentType != "application/json" {
		t.Errorf("Expected Content-Type application/json, got %s", contentType)
	}
}

func TestHealthChecker_ServeHTTP_MethodNotAllowed(t *testing.T) {
	// Initialize stats
	stats.Init()

	// Create health checker
	checker := NewHealthChecker(nil, nil, nil)

	// Create test request with POST method
	req := httptest.NewRequest(http.MethodPost, "/health", nil)
	w := httptest.NewRecorder()

	// Serve request
	checker.ServeHTTP(w, req)

	// Check response
	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("Expected status code 405, got %d", w.Code)
	}
}

func TestHealthChecker_DetermineOverallStatus(t *testing.T) {
	checker := NewHealthChecker(nil, nil, nil)

	tests := []struct {
		name        string
		connHealth  ConnectionHealth
		wsHealth    WebSocketHealth
		redisHealth RedisHealth
		expected    string
	}{
		{
			name: "all healthy",
			connHealth: ConnectionHealth{
				Status: "healthy",
			},
			wsHealth: WebSocketHealth{
				Status: "healthy",
			},
			redisHealth: RedisHealth{
				Status: "healthy",
			},
			expected: "healthy",
		},
		{
			name: "connection unhealthy",
			connHealth: ConnectionHealth{
				Status: "unhealthy",
			},
			wsHealth: WebSocketHealth{
				Status: "healthy",
			},
			redisHealth: RedisHealth{
				Status: "healthy",
			},
			expected: "unhealthy",
		},
		{
			name: "redis unhealthy",
			connHealth: ConnectionHealth{
				Status: "healthy",
			},
			wsHealth: WebSocketHealth{
				Status: "healthy",
			},
			redisHealth: RedisHealth{
				Status: "unhealthy",
			},
			expected: "degraded",
		},
		{
			name: "connection degraded",
			connHealth: ConnectionHealth{
				Status: "degraded",
			},
			wsHealth: WebSocketHealth{
				Status: "healthy",
			},
			redisHealth: RedisHealth{
				Status: "healthy",
			},
			expected: "degraded",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := checker.determineOverallStatus(tt.connHealth, tt.wsHealth, tt.redisHealth)
			if result != tt.expected {
				t.Errorf("Expected %s, got %s", tt.expected, result)
			}
		})
	}
}
