package ctp

import (
	"fmt"
	"runtime/debug"

	"github.com/pseudocodes/open-md-gateway-go/pkg/logger"
	"go.uber.org/zap"
)

// safeGoCTPCall 安全地调用 goctp 函数，捕获 panic 并恢复
// 这个函数包装所有 goctp 调用以防止 CGO panic 导致整个进程崩溃
func safeGoCTPCall(fn func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			// 捕获 panic 并转换为错误
			stack := debug.Stack()
			err = fmt.Errorf("goctp panic recovered: %v", r)

			logger.Error("goctp panic recovered",
				zap.Any("panic", r),
				zap.String("stack", string(stack)))
		}
	}()

	// 执行函数
	fn()
	return nil
}

// safeGoCTPCallWithReturn 安全地调用返回值的 goctp 函数
func safeGoCTPCallWithReturn(fn func() int) (result int, err error) {
	defer func() {
		if r := recover(); r != nil {
			// 捕获 panic 并转换为错误
			stack := debug.Stack()
			err = fmt.Errorf("goctp panic recovered: %v", r)
			result = -1

			logger.Error("goctp panic recovered",
				zap.Any("panic", r),
				zap.String("stack", string(stack)))
		}
	}()

	// 执行函数并获取返回值
	result = fn()
	return result, nil
}

// CTPError 表示 CTP API 错误
type CTPError struct {
	ErrorID  int
	ErrorMsg string
	Context  string
}

// Error 实现 error 接口
func (e *CTPError) Error() string {
	if e.Context != "" {
		return fmt.Sprintf("CTP error [%d]: %s (context: %s)", e.ErrorID, e.ErrorMsg, e.Context)
	}
	return fmt.Sprintf("CTP error [%d]: %s", e.ErrorID, e.ErrorMsg)
}

// NewCTPError 创建新的 CTP 错误
func NewCTPError(errorID int, errorMsg, context string) *CTPError {
	return &CTPError{
		ErrorID:  errorID,
		ErrorMsg: errorMsg,
		Context:  context,
	}
}

// IsCTPError 检查错误是否为 CTP 错误
func IsCTPError(err error) bool {
	_, ok := err.(*CTPError)
	return ok
}
