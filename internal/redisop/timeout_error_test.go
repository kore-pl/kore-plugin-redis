package redisop

import (
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pengtang1024/kore/pkg/pluginapi"
)

// deadlineConn 是固定返回 deadline 超时的假连接，用于不依赖真实时钟地验证超时文案。
type deadlineConn struct{ nopConn }

func (deadlineConn) Read([]byte) (int, error)  { return 0, os.ErrDeadlineExceeded }
func (deadlineConn) Write([]byte) (int, error) { return 0, os.ErrDeadlineExceeded }

// TestTimeoutErrorUnifiedMessage 命令读写超时必须走 timeoutError：
// 文案含「操作超时（<实际时长>）」+ 已断开提示 + 可操作提示，错误码 E_UPSTREAM，
// 且底层错误经 Unwrap 可被 errors.Is 检出。
func TestTimeoutErrorUnifiedMessage(t *testing.T) {
	conn := newRespConn(deadlineConn{}, 2*time.Second)
	_, err := conn.do("INFO")
	assertUnifiedTimeout(t, err, 2*time.Second)
}

// TestClientInfoTimeoutMessage 用真实 TCP 慢上游验证生产 deadline 路径：
// 实例 timeout_s=1 到点返回统一超时文案（时长取自实际生效的 timeout_s），而不是原生裸错。
func TestClientInfoTimeoutMessage(t *testing.T) {
	port := startSilentRedis(t)
	client := NewClient()
	begin := time.Now()
	_, err := client.Info(InstanceConfig{Name: "default", Host: "127.0.0.1", Port: port, TimeoutS: 1})
	elapsed := time.Since(begin)

	assertUnifiedTimeout(t, err, time.Second)
	if elapsed < time.Second {
		t.Fatalf("调用 %s 就返回，短于 timeout_s=1s：deadline 未生效", elapsed)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("调用 %s 才返回，超出 1s deadline 的合理上限：超时未生效", elapsed)
	}
}

// assertUnifiedTimeout 校验统一超时契约（文案 / 错误码 / 底错可追溯）。
func assertUnifiedTimeout(t *testing.T, err error, d time.Duration) {
	t.Helper()
	if err == nil {
		t.Fatal("超时路径必须返回错误，实际为 nil")
	}
	var op *OpError
	if !errors.As(err, &op) {
		t.Fatalf("错误 %v 不是 *OpError，无法保留协议错误码", err)
	}
	if op.Code != pluginapi.E_UPSTREAM {
		t.Fatalf("错误码=%q，期望 %q（message=%q）", op.Code, pluginapi.E_UPSTREAM, op.Message)
	}
	for _, want := range []string{
		"操作超时（" + d.String() + "）",
		"已断开 Redis 连接",
		"timeout_s",
	} {
		if !strings.Contains(op.Message, want) {
			t.Fatalf("超时文案 %q 缺少 %q", op.Message, want)
		}
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("底层 deadline 错误未被 wrap：%v", err)
	}
}

// startSilentRedis 启动只收不回的 TCP 服务：客户端命令能发出，但永远等不到回复。
func startSilentRedis(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("启动静默上游失败：%v", err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(io.Discard, c)
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		wg.Wait()
	})
	return listener.Addr().(*net.TCPAddr).Port
}
