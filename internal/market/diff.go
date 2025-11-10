package market

import (
	"reflect"
)

// CalculateDiff 计算两个行情数据之间的差异
// 返回仅包含更改字段的 map
// 如果 oldData 为 nil，返回完整的 newData
func CalculateDiff(oldData, newData map[string]interface{}) map[string]interface{} {
	// 如果旧数据为空，返回完整的新数据
	if oldData == nil {
		return newData
	}

	// 如果新数据为空，返回空 map
	if newData == nil {
		return make(map[string]interface{})
	}

	diff := make(map[string]interface{})

	// 遍历新数据的所有字段
	for key, newValue := range newData {
		oldValue, exists := oldData[key]

		// 如果字段不存在于旧数据中，或者值发生了变化，添加到差异中
		if !exists || !isEqual(oldValue, newValue) {
			diff[key] = newValue
		}
	}

	// 始终包含 instrument_id 和 timestamp 字段，即使它们没有变化
	// 这些字段对于识别数据至关重要
	if instrumentID, ok := newData["instrument_id"]; ok {
		diff["instrument_id"] = instrumentID
	}
	if timestamp, ok := newData["timestamp"]; ok {
		diff["timestamp"] = timestamp
	}

	return diff
}

// CalculateDiffWithKeys 计算指定字段的差异
// 只比较 keys 中指定的字段
func CalculateDiffWithKeys(oldData, newData map[string]interface{}, keys []string) map[string]interface{} {
	// 如果旧数据为空，返回指定字段的新数据
	if oldData == nil {
		diff := make(map[string]interface{})
		for _, key := range keys {
			if value, ok := newData[key]; ok {
				diff[key] = value
			}
		}
		return diff
	}

	// 如果新数据为空，返回空 map
	if newData == nil {
		return make(map[string]interface{})
	}

	diff := make(map[string]interface{})

	// 只比较指定的字段
	for _, key := range keys {
		newValue, newExists := newData[key]
		oldValue, oldExists := oldData[key]

		// 如果字段在新数据中存在，且（不存在于旧数据中或值发生了变化）
		if newExists && (!oldExists || !isEqual(oldValue, newValue)) {
			diff[key] = newValue
		}
	}

	return diff
}

// MergeData 合并两个数据 map
// 用 newData 中的值更新 baseData
func MergeData(baseData, newData map[string]interface{}) map[string]interface{} {
	if baseData == nil {
		baseData = make(map[string]interface{})
	}

	for key, value := range newData {
		baseData[key] = value
	}

	return baseData
}

// isEqual 比较两个值是否相等
// 处理不同类型的比较
func isEqual(a, b interface{}) bool {
	// 使用 reflect.DeepEqual 进行深度比较
	if reflect.DeepEqual(a, b) {
		return true
	}

	// 处理数值类型的比较
	// JSON 解析可能会将数字解析为 float64
	aFloat, aIsFloat := toFloat64(a)
	bFloat, bIsFloat := toFloat64(b)

	if aIsFloat && bIsFloat {
		// 对于浮点数，使用小的容差进行比较
		return floatEqual(aFloat, bFloat, 1e-9)
	}

	return false
}

// toFloat64 尝试将值转换为 float64
func toFloat64(v interface{}) (float64, bool) {
	switch val := v.(type) {
	case float64:
		return val, true
	case float32:
		return float64(val), true
	case int:
		return float64(val), true
	case int32:
		return float64(val), true
	case int64:
		return float64(val), true
	case uint:
		return float64(val), true
	case uint32:
		return float64(val), true
	case uint64:
		return float64(val), true
	default:
		return 0, false
	}
}

// floatEqual 比较两个浮点数是否在容差范围内相等
func floatEqual(a, b, epsilon float64) bool {
	if a == b {
		return true
	}

	diff := a - b
	if diff < 0 {
		diff = -diff
	}

	return diff < epsilon
}

// GetChangedFields 获取发生变化的字段列表
func GetChangedFields(oldData, newData map[string]interface{}) []string {
	if oldData == nil {
		// 如果旧数据为空，所有字段都是新的
		fields := make([]string, 0, len(newData))
		for key := range newData {
			fields = append(fields, key)
		}
		return fields
	}

	changedFields := make([]string, 0)

	for key, newValue := range newData {
		oldValue, exists := oldData[key]
		if !exists || !isEqual(oldValue, newValue) {
			changedFields = append(changedFields, key)
		}
	}

	return changedFields
}

// HasChanges 检查两个数据是否有差异
func HasChanges(oldData, newData map[string]interface{}) bool {
	if oldData == nil {
		return len(newData) > 0
	}

	if len(newData) == 0 {
		return false
	}

	// 检查是否有任何字段发生变化
	for key, newValue := range newData {
		oldValue, exists := oldData[key]
		if !exists || !isEqual(oldValue, newValue) {
			return true
		}
	}

	return false
}
