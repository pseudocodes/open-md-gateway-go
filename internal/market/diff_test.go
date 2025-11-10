package market

import (
	"testing"
)

func TestCalculateDiff(t *testing.T) {
	t.Run("First data (oldData is nil)", func(t *testing.T) {
		newData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
			"volume":        12345,
		}

		diff := CalculateDiff(nil, newData)

		// 应该返回完整的新数据
		if len(diff) != len(newData) {
			t.Errorf("Expected diff length %d, got %d", len(newData), len(diff))
		}

		if diff["instrument_id"] != "rb2505" {
			t.Errorf("Expected instrument_id=rb2505, got %v", diff["instrument_id"])
		}
	})

	t.Run("No changes", func(t *testing.T) {
		oldData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
			"volume":        12345,
		}

		newData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
			"volume":        12345,
		}

		diff := CalculateDiff(oldData, newData)

		// 应该只包含 instrument_id 和 timestamp（如果存在）
		if _, ok := diff["instrument_id"]; !ok {
			t.Error("instrument_id should always be included")
		}

		// last_price 和 volume 没有变化，不应该在 diff 中
		if _, ok := diff["last_price"]; ok {
			t.Error("last_price should not be in diff when unchanged")
		}
	})

	t.Run("Price changed", func(t *testing.T) {
		oldData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
			"volume":        12345,
		}

		newData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4181.0,
			"volume":        12345,
		}

		diff := CalculateDiff(oldData, newData)

		// 应该包含 instrument_id 和 last_price
		if diff["instrument_id"] != "rb2505" {
			t.Error("instrument_id should be included")
		}

		if diff["last_price"] != 4181.0 {
			t.Errorf("Expected last_price=4181.0, got %v", diff["last_price"])
		}

		// volume 没有变化，不应该在 diff 中
		if _, ok := diff["volume"]; ok {
			t.Error("volume should not be in diff when unchanged")
		}
	})

	t.Run("Multiple fields changed", func(t *testing.T) {
		oldData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
			"volume":        12345,
			"bid_price1":    4179.0,
		}

		newData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4181.0,
			"volume":        12350,
			"bid_price1":    4179.0,
		}

		diff := CalculateDiff(oldData, newData)

		if diff["last_price"] != 4181.0 {
			t.Error("last_price should be in diff")
		}

		if diff["volume"] != 12350 {
			t.Error("volume should be in diff")
		}

		if _, ok := diff["bid_price1"]; ok {
			t.Error("bid_price1 should not be in diff when unchanged")
		}
	})
}

func TestCalculateDiffWithKeys(t *testing.T) {
	oldData := map[string]interface{}{
		"instrument_id": "rb2505",
		"last_price":    4180.0,
		"volume":        12345,
		"bid_price1":    4179.0,
	}

	newData := map[string]interface{}{
		"instrument_id": "rb2505",
		"last_price":    4181.0,
		"volume":        12350,
		"bid_price1":    4179.0,
	}

	// 只比较 last_price 和 volume
	keys := []string{"last_price", "volume"}
	diff := CalculateDiffWithKeys(oldData, newData, keys)

	if diff["last_price"] != 4181.0 {
		t.Error("last_price should be in diff")
	}

	if diff["volume"] != 12350 {
		t.Error("volume should be in diff")
	}

	// instrument_id 和 bid_price1 不在 keys 中，不应该在 diff 中
	if _, ok := diff["instrument_id"]; ok {
		t.Error("instrument_id should not be in diff")
	}

	if _, ok := diff["bid_price1"]; ok {
		t.Error("bid_price1 should not be in diff")
	}
}

func TestMergeData(t *testing.T) {
	baseData := map[string]interface{}{
		"instrument_id": "rb2505",
		"last_price":    4180.0,
		"volume":        12345,
	}

	newData := map[string]interface{}{
		"last_price": 4181.0,
		"volume":     12350,
		"bid_price1": 4179.0,
	}

	merged := MergeData(baseData, newData)

	if merged["instrument_id"] != "rb2505" {
		t.Error("instrument_id should be preserved")
	}

	if merged["last_price"] != 4181.0 {
		t.Error("last_price should be updated")
	}

	if merged["volume"] != 12350 {
		t.Error("volume should be updated")
	}

	if merged["bid_price1"] != 4179.0 {
		t.Error("bid_price1 should be added")
	}
}

func TestHasChanges(t *testing.T) {
	t.Run("No changes", func(t *testing.T) {
		oldData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
		}

		newData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
		}

		if HasChanges(oldData, newData) {
			t.Error("Should not have changes")
		}
	})

	t.Run("Has changes", func(t *testing.T) {
		oldData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
		}

		newData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4181.0,
		}

		if !HasChanges(oldData, newData) {
			t.Error("Should have changes")
		}
	})

	t.Run("Old data is nil", func(t *testing.T) {
		newData := map[string]interface{}{
			"instrument_id": "rb2505",
			"last_price":    4180.0,
		}

		if !HasChanges(nil, newData) {
			t.Error("Should have changes when oldData is nil")
		}
	})
}

func TestGetChangedFields(t *testing.T) {
	oldData := map[string]interface{}{
		"instrument_id": "rb2505",
		"last_price":    4180.0,
		"volume":        12345,
	}

	newData := map[string]interface{}{
		"instrument_id": "rb2505",
		"last_price":    4181.0,
		"volume":        12345,
	}

	fields := GetChangedFields(oldData, newData)

	// 应该只有 last_price 发生了变化
	if len(fields) != 1 {
		t.Errorf("Expected 1 changed field, got %d", len(fields))
	}

	if len(fields) > 0 && fields[0] != "last_price" {
		t.Errorf("Expected changed field to be last_price, got %s", fields[0])
	}
}

func TestIsEqual(t *testing.T) {
	tests := []struct {
		name     string
		a        interface{}
		b        interface{}
		expected bool
	}{
		{"Same strings", "test", "test", true},
		{"Different strings", "test1", "test2", false},
		{"Same integers", 123, 123, true},
		{"Same floats", 123.45, 123.45, true},
		{"Int and float equal", 123, 123.0, true},
		{"Int and float different", 123, 124.0, false},
		{"Nil values", nil, nil, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isEqual(tt.a, tt.b)
			if result != tt.expected {
				t.Errorf("isEqual(%v, %v) = %v, want %v", tt.a, tt.b, result, tt.expected)
			}
		})
	}
}
