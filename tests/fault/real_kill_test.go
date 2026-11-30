//go:build linux

// 真实 SIGKILL 用例：用真实 OS 子进程充当 Redis 上游（测试二进制以替身模式重跑，
// 监听真实 TCP、实现最小 RESP 读完命令后挂起），生产 RESP Client 真实建连；测试从
// 外部 kill -9 替身，断言业务方法不会把「上游进程被强杀」当成成功。
//
// 分两层取证：
//   - 方法级：redisop.Call 返回可读 E_UPSTREAM（含 EOF/连接重置原文）且无结果体；
//   - 归因级：子进程 WaitStatus.Signaled()==SIGKILL（内核级证据），kill(pid,0)=ESRCH。
package fault

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pengtang1024/kore-plugin-redis/internal/redisop"
	"github.com/pengtang1024/kore/pkg/pluginapi"
)

const (
	// realStubEnv 标记「当前进程是 SIGKILL 用例的 RESP 替身」。
	realStubEnv = "KORE_REDIS_REAL_STUB"
	// 替身启动参数的三个环境变量：监听地址、就绪标志、已收到命令标志。
	realStubAddrEnv     = "KORE_REDIS_REAL_STUB_ADDR"
	realStubReadyEnv    = "KORE_REDIS_REAL_STUB_READY"
	realStubAcceptedEnv = "KORE_REDIS_REAL_STUB_ACCEPTED"
)

// TestRealSIGKILLReadableFailure 真实 SIGKILL（方法级契约）：真实子进程收到 INFO 后
// 被 kill -9，redis.info 必须返回可读的 E_UPSTREAM 且无结果体；杀死后再调一次必须
// 得到连接拒绝的可读失败——证明「上游进程没了」不会被读成成功或含糊超时。
func TestRealSIGKILLReadableFailure(t *testing.T) {
	redisRequireRealFault(t)
	binary, err := os.Executable()
	if err != nil {
		t.Fatalf("定位测试二进制失败：%v", err)
	}

	dir := t.TempDir()
	port := freeTCPPort(t)
	ready := filepath.Join(dir, "stub.ready")
	accepted := filepath.Join(dir, "stub.accepted")
	logPath := filepath.Join(dir, "stub.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("创建子进程日志失败：%v", err)
	}
	defer func() { _ = logFile.Close() }()

	cmd := exec.Command(binary, "-test.run=^TestRealFaultRespStubProcess$", "-test.v")
	cmd.Env = append(os.Environ(),
		realStubEnv+"=1",
		realStubAddrEnv+"="+fmt.Sprintf("127.0.0.1:%d", port),
		realStubReadyEnv+"="+ready,
		realStubAcceptedEnv+"="+accepted,
	)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动真实子进程替身失败：%v", err)
	}
	waited := false
	t.Cleanup(func() {
		if !waited && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	waitForFile(t, ready, 5*time.Second, logPath)

	instances := []redisop.InstanceConfig{
		{Name: "default", Host: "127.0.0.1", Port: port, TimeoutS: 10},
	}
	out := callRedisAsync("redis.info", `{}`, instances)
	waitForFile(t, accepted, 5*time.Second, logPath)

	pid := cmd.Process.Pid
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatalf("kill -9 真实子进程 pid=%d 失败：%v", pid, err)
	}
	waitErr := cmd.Wait()
	waited = true

	// 归因级：内核确认子进程被 SIGKILL 终止，而不是「测试自己伪造的错误」。
	if waitErr == nil {
		t.Fatal("子进程被 kill -9 后 Wait 仍返回 nil（未真杀）")
	}
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		t.Fatalf("子进程退出错误 %v 不是 *exec.ExitError", waitErr)
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok {
		t.Fatalf("子进程状态不是 syscall.WaitStatus：%T", exitErr.Sys())
	}
	if !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("子进程终止状态 = %v（signaled=%v），期望 SIGKILL", status, status.Signaled())
	}
	if !strings.Contains(exitErr.Error(), "signal: killed") {
		t.Fatalf("原生错误文本 %q 未含 \"signal: killed\"", exitErr.Error())
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("kill(pid,0)=%v，期望 ESRCH（进程未被回收）", err)
	}

	// 方法级：被杀瞬间仍在等待 INFO 回复，方法必须返回可读失败且无结果体。
	outcome := awaitRedisCall(t, out)
	if outcome.perr == nil {
		t.Fatalf("真实上游被 SIGKILL 后 redis.info 返回成功（静默成功）：%s", outcome.raw)
	}
	if outcome.raw != nil {
		t.Fatalf("故障时不应带结果体：%s", outcome.raw)
	}
	if outcome.perr.Code != pluginapi.E_UPSTREAM {
		t.Fatalf("错误码=%q，期望 %q（message=%q）", outcome.perr.Code, pluginapi.E_UPSTREAM, outcome.perr.Message)
	}
	if !strings.Contains(outcome.perr.Message, "INFO 失败") {
		t.Fatalf("错误信息 %q 未标明 INFO 失败", outcome.perr.Message)
	}
	if !strings.Contains(outcome.perr.Message, "EOF") &&
		!strings.Contains(outcome.perr.Message, "connection reset") &&
		!strings.Contains(outcome.perr.Message, "broken pipe") {
		t.Fatalf("错误信息 %q 未含原生传输错误（EOF/connection reset/broken pipe）", outcome.perr.Message)
	}
	if strings.Contains(outcome.perr.Message, "超时") {
		t.Fatalf("错误落到超时分支，说明方法不是被 SIGKILL 触发的：%q", outcome.perr.Message)
	}

	// 子进程已死：再调用必须是可读连接拒绝，而不是成功或含糊错误。
	raw2, perr2 := redisop.Call("redis.info", json.RawMessage(`{}`), instances, nil)
	if perr2 == nil || raw2 != nil {
		t.Fatalf("上游进程已死但 redis.info 返回成功（raw=%s）", raw2)
	}
	if perr2.Code != pluginapi.E_UPSTREAM {
		t.Fatalf("连接拒绝错误码=%q，期望 %q（message=%q）", perr2.Code, pluginapi.E_UPSTREAM, perr2.Message)
	}
	if !strings.Contains(perr2.Message, "连接 Redis") || !strings.Contains(perr2.Message, "connection refused") {
		t.Fatalf("连接拒绝错误信息不可读：%q", perr2.Message)
	}
	if strings.Contains(perr2.Message, "超时") {
		t.Fatalf("连接拒绝场景落到超时分支：%q", perr2.Message)
	}

	t.Logf("真实 SIGKILL 证据：真实子进程 pid=%d 被 kill -9（WaitStatus.Signaled=true）；"+
		"redis.info 返回 %s（%q）；结果体为空；后置调用返回 %s（%q）；kill(pid,0)=ESRCH",
		pid, outcome.perr.Code, outcome.perr.Message, perr2.Code, perr2.Message)
}

// TestRealFaultRespStubProcess 是 SIGKILL 用例的子进程替身：真实 OS 进程监听 TCP，
// 等生产 Client 发来命令后落 accepted 标志并挂起，等待父用例 kill -9。
//
// 普通 go test 不执行（skip）；只有父用例带 KORE_REDIS_REAL_STUB=1 重跑本测试二进制时
// 才进入替身分支。这里用重跑测试二进制而不是外部程序，保证替身 PID 就是父用例
// Start/Wait 的那个真实子进程，且不引入 redis-server/python 等额外依赖。
func TestRealFaultRespStubProcess(t *testing.T) {
	if os.Getenv(realStubEnv) != "1" {
		t.Skip("本用例仅作为真实 SIGKILL 用例的子进程替身；普通 go test 不执行")
	}
	addr := os.Getenv(realStubAddrEnv)
	ready := os.Getenv(realStubReadyEnv)
	accepted := os.Getenv(realStubAcceptedEnv)
	if addr == "" || ready == "" || accepted == "" {
		fmt.Fprintf(os.Stderr, "替身缺少环境变量：addr=%q ready=%q accepted=%q\n", addr, ready, accepted)
		os.Exit(97)
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "替身监听 %s 失败：%v\n", addr, err)
		os.Exit(97)
	}
	defer func() { _ = listener.Close() }()
	if err := os.WriteFile(ready, []byte("ready"), 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "替身写就绪标志失败：%v\n", err)
		os.Exit(97)
	}
	conn, err := listener.Accept()
	if err != nil {
		fmt.Fprintf(os.Stderr, "替身接受连接失败：%v\n", err)
		os.Exit(97)
	}
	defer func() { _ = conn.Close() }()
	buffer := make([]byte, 4096)
	n, err := conn.Read(buffer)
	if err != nil {
		fmt.Fprintf(os.Stderr, "替身读取命令失败：%v\n", err)
		os.Exit(97)
	}
	if err := os.WriteFile(accepted, []byte(fmt.Sprintf("accepted %d bytes", n)), 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "替身写已收命令标志失败：%v\n", err)
		os.Exit(97)
	}
	// 保持连接打开但不回复：模拟「上游收到命令后卡死/被强杀」，让 Client 阻塞在读回复。
	select {}
}
