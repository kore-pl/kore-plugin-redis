package redisop

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/pengtang1024/kore/pkg/pluginapi"
)

// OpError 是执行面带协议错误码的错误，classify 优先用它，避免二次加工时丢码。
type OpError struct {
	Code    string
	Message string
	// cause 是被包装的底层错误（超时路径为网络超时原文），供 errors.Is/As 追溯。
	cause error
}

// Error 实现 error 接口。
func (e *OpError) Error() string { return e.Code + ": " + e.Message }

// Unwrap 暴露底层错误，使 errors.Is(err, os.ErrDeadlineExceeded) 等判断可穿透。
func (e *OpError) Unwrap() error { return e.cause }

// opErrorf 构造带协议错误码的执行面错误。
func opErrorf(code, format string, args ...any) *OpError {
	return &OpError{Code: code, Message: fmt.Sprintf(format, args...)}
}

// timeoutError 统一超时错误文案：含实际生效时长、可操作提示，并 wrap 底层错误。
// 错误码保持 E_UPSTREAM；cause 只进入 Unwrap 链与文案尾部，不吞掉底错。
func timeoutError(d time.Duration, cause error) *OpError {
	message := fmt.Sprintf("操作超时（%s），已断开 Redis 连接；请检查网络连通性与 Redis 负载，或调大实例配置项 timeout_s 后重试", d)
	if cause != nil {
		message += fmt.Sprintf("（底层错误: %v）", cause)
	}
	return &OpError{Code: pluginapi.E_UPSTREAM, Message: message, cause: cause}
}

// isTimeoutError 判断错误链上是否为网络超时（含 net.Error.Timeout 与 deadline 超时）。
func isTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	var netErr interface{ Timeout() bool }
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return errors.Is(err, os.ErrDeadlineExceeded)
}

// errorText 把执行面错误压成可放进 per-instance error 字段的文本（不含密码）。
func errorText(err error) string {
	var op *OpError
	if errors.As(err, &op) {
		return op.Message
	}
	return err.Error()
}

// sanitizeSecrets 把已知密码从错误文本中抹掉并截断，避免上游回显导致泄漏。
func sanitizeSecrets(message string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" {
			message = strings.ReplaceAll(message, secret, "***")
		}
	}
	if runes := []rune(message); len(runes) > maxErrorRunes {
		message = string(runes[:maxErrorRunes]) + "…"
	}
	return message
}
