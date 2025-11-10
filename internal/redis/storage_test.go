package redis

import (
	"testing"
	"time"

	"go.uber.org/zap"
)

// TestStoreLatestQuote tests storing and retrieving latest quotes
func TestStoreLatestQuote(t *testing.T) {
	// Skip if Redis is not available
	client, err := NewClient("127.0.0.1", 6379, zap.NewNop())
	if err != nil {
		t.Skip("Redis not available, skipping test")
		return
	}
	defer client.Close()

	// Test data
	instrumentID := "test_rb2501"
	data := map[string]interface{}{
		"instrument_id": instrumentID,
		"last_price":    4180.0,
		"volume":        12345,
		"timestamp":     time.Now().UnixMilli(),
	}

	// Store quote
	err = client.StoreLatestQuote(instrumentID, data)
	if err != nil {
		t.Fatalf("Failed to store latest quote: %v", err)
	}

	// Retrieve quote
	retrieved, err := client.GetLatestQuote(instrumentID)
	if err != nil {
		t.Fatalf("Failed to get latest quote: %v", err)
	}

	// Verify data
	if retrieved["instrument_id"] != instrumentID {
		t.Errorf("Expected instrument_id %s, got %v", instrumentID, retrieved["instrument_id"])
	}

	if retrieved["last_price"] != 4180.0 {
		t.Errorf("Expected last_price 4180.0, got %v", retrieved["last_price"])
	}

	// Cleanup
	client.Del(instrumentID)
}

// TestStoreHistoricalTick tests storing historical ticks
func TestStoreHistoricalTick(t *testing.T) {
	// Skip if Redis is not available
	client, err := NewClient("127.0.0.1", 6379, zap.NewNop())
	if err != nil {
		t.Skip("Redis not available, skipping test")
		return
	}
	defer client.Close()

	// Test data
	instrumentID := "test_rb2502"
	timestampMs := time.Now().UnixMilli()
	data := map[string]interface{}{
		"instrument_id": instrumentID,
		"last_price":    4181.0,
		"volume":        12346,
		"timestamp":     timestampMs,
	}

	// Store historical tick
	err = client.StoreHistoricalTick(instrumentID, timestampMs, data)
	if err != nil {
		t.Fatalf("Failed to store historical tick: %v", err)
	}

	// Verify tick count
	count, err := client.GetHistoricalTickCount(instrumentID)
	if err != nil {
		t.Fatalf("Failed to get historical tick count: %v", err)
	}

	if count < 1 {
		t.Errorf("Expected at least 1 historical tick, got %d", count)
	}

	// Cleanup
	client.DeleteInstrumentData(instrumentID)
}

// TestStoreBatch tests batch storage
func TestStoreBatch(t *testing.T) {
	// Skip if Redis is not available
	client, err := NewClient("127.0.0.1", 6379, zap.NewNop())
	if err != nil {
		t.Skip("Redis not available, skipping test")
		return
	}
	defer client.Close()

	// Test data
	items := []StoreItem{
		{
			InstrumentID: "test_rb2503",
			Data: map[string]interface{}{
				"instrument_id": "test_rb2503",
				"last_price":    4182.0,
				"volume":        12347,
			},
			TimestampMs: time.Now().UnixMilli(),
			Historical:  true,
		},
		{
			InstrumentID: "test_rb2504",
			Data: map[string]interface{}{
				"instrument_id": "test_rb2504",
				"last_price":    4183.0,
				"volume":        12348,
			},
			TimestampMs: time.Now().UnixMilli(),
			Historical:  true,
		},
	}

	// Store batch
	err = client.StoreBatch(items)
	if err != nil {
		t.Fatalf("Failed to store batch: %v", err)
	}

	// Verify first item
	retrieved, err := client.GetLatestQuote("test_rb2503")
	if err != nil {
		t.Fatalf("Failed to get latest quote: %v", err)
	}

	if retrieved["last_price"] != 4182.0 {
		t.Errorf("Expected last_price 4182.0, got %v", retrieved["last_price"])
	}

	// Cleanup
	client.DeleteInstrumentData("test_rb2503")
	client.DeleteInstrumentData("test_rb2504")
}

// TestGetHistoricalTicks tests retrieving historical ticks
func TestGetHistoricalTicks(t *testing.T) {
	// Skip if Redis is not available
	client, err := NewClient("127.0.0.1", 6379, zap.NewNop())
	if err != nil {
		t.Skip("Redis not available, skipping test")
		return
	}
	defer client.Close()

	// Test data
	instrumentID := "test_rb2505"
	now := time.Now()

	// Store multiple ticks
	for i := 0; i < 5; i++ {
		timestampMs := now.Add(time.Duration(i) * time.Second).UnixMilli()
		data := map[string]interface{}{
			"instrument_id": instrumentID,
			"last_price":    4180.0 + float64(i),
			"volume":        12345 + i,
			"timestamp":     timestampMs,
		}

		err = client.StoreHistoricalTick(instrumentID, timestampMs, data)
		if err != nil {
			t.Fatalf("Failed to store historical tick: %v", err)
		}
	}

	// Retrieve ticks
	startMs := now.Add(-1 * time.Second).UnixMilli()
	endMs := now.Add(10 * time.Second).UnixMilli()

	ticks, err := client.GetHistoricalTicks(instrumentID, startMs, endMs)
	if err != nil {
		t.Fatalf("Failed to get historical ticks: %v", err)
	}

	if len(ticks) != 5 {
		t.Errorf("Expected 5 historical ticks, got %d", len(ticks))
	}

	// Cleanup
	client.DeleteInstrumentData(instrumentID)
}
