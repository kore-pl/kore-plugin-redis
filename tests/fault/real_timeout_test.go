//go:build linux

// 真实超时用例：慢上游是真实 OS 子进程（本测试二进制以替身模式重跑）——监听真实
// TCP、收到生产客户端的 INFO 后延迟 5s 才回复；生产 RESP 客户端按实例契约
// timeout_s=1 设置读写截止时间，到点必须返回可读 E_UPSTREAM 并断开连接。
//
// 取证四层：
//   - 方法级：redisop.Call 返回 E_UPSTREAM（统一超时文案「操作超时（1s）」+「已断开
//     Redis 连接」+ 可操作提示 timeout_s，并保留原生 i/o timeout 原文）且无结果体；
//   - 时序级：调用在最小生产整秒（1s）到点返回、远早于替身的 5s 回复；返回时替身
//     仍存活（超时不是测试杀进程伪装的），且替身始终没有发出回复；
//   - 连接级：替身观察到客户端 EOF——证明生产真的「到点断开连接」而不是挂住；
//   - 回收级：替身由测试 Kill+Wait 回收，kill(pid,0)=ESRCH（无僵尸 / 无残留进程）。
//
// 关于任务卡里的「context 100ms」：redis 生产面是纯 RESP 客户端（internal/redisop），
// 没有特权 runner；超时粒度由实例契约 timeout_s 决定且是整秒（config.go:37
// minTimeoutS=1，internal/redisop/types.go 的 InstanceConfig.TimeoutS 为 int 秒）。
// 100ms 这种子秒 context 只能存在于测试自建的 runner 里，不构成生产超时证据。
// 本用例用生产可表达的最小整秒把「慢上游 5s 未回复 vs 生产 1s 到点返回」钉成真实超时。
package fault

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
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
	// realSlowStubEnv 标记「当前进程是真实超时用例的慢上游替身」。
	realSlowStubEnv = "KORE_REDIS_REAL_SLOW_STUB"
	// 替身启动参数：监听地址、就绪标志、已收命令标志、客户端断开标志、已回复标志。
	realSlowAddrEnv     = "KORE_REDIS_REAL_SLOW_ADDR"
	realSlowReadyEnv    = "KORE_REDIS_REAL_SLOW_READY"
	realSlowReceivedEnv = "KORE_REDIS_REAL_SLOW_RECEIVED"
	realSlowClosedEnv   = "KORE_REDIS_REAL_SLOW_CLOSED"
	realSlowRepliedEnv  = "KORE_REDIS_REAL_SLOW_REPLIED"

	// realProductionTimeoutS 是生产契约允许的最小超时（整秒；config.go:37 minTimeoutS=1）。
	realProductionTimeoutS = 1

	// realSlowReplyDelay 是慢上游收到命令后延迟回复的时长：远大于 1s 生产超时，
	// 用来证明「先到点返回、回复始终没被读到」。
	realSlowReplyDelay = 5 * time.Second

	// realSlowReplyPayload 是延迟回复的合法 INFO bulk 正文：若生产超时失效、客户端
	// 真的等到这条回复，用例会看到成功结果（而不是含糊的解析错误），失败原因更直白。
	realSlowReplyPayload = "redis_version:7.2.4\r\n"
)

// TestRealTimeoutReadableFailure 真实超时：慢上游真实子进程 5s 才回复，生产客户端
// 按 timeout_s=1 到点返回 E_UPSTREAM + 统一超时文案（操作超时（1s）/已断开 Redis 连接/
// timeout_s 提示 + 原生 i/o timeout 原文），无结果体；连接被主动断开且替身进程被回收。
func TestRealTimeoutReadableFailure(t *testing.T) {
	redisRequireRealFault(t)
	binary, err := os.Executable()
	if err != nil {
		t.Fatalf("定位测试二进制失败：%v", err)
	}

	dir := t.TempDir()
	port := freeTCPPort(t)
	ready := filepath.Join(dir, "slow.ready")
	received := filepath.Join(dir, "slow.received")
	closed := filepath.Join(dir, "slow.closed")
	replied := filepath.Join(dir, "slow.replied")
	logPath := filepath.Join(dir, "slow.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("创建子进程日志失败：%v", err)
	}
	defer func() { _ = logFile.Close() }()

	cmd := exec.Command(binary, "-test.run=^TestRealSlowUpstreamStubProcess$", "-test.v")
	cmd.Env = append(os.Environ(),
		realSlowStubEnv+"=1",
		realSlowAddrEnv+"="+fmt.Sprintf("127.0.0.1:%d", port),
		realSlowReadyEnv+"="+ready,
		realSlowReceivedEnv+"="+received,
		realSlowClosedEnv+"="+closed,
		realSlowRepliedEnv+"="+replied,
	)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动真实慢上游子进程失败：%v", err)
	}
	waited := false
	t.Cleanup(func() {
		if !waited && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	waitForFile(t, ready, 5*time.Second, logPath)

	pid := cmd.Process.Pid
	if pid <= 0 {
		t.Fatal("慢上游子进程没有有效 PID")
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("慢上游子进程 pid=%d 启动后不可见：%v", pid, err)
	}

	instances := []redisop.InstanceConfig{
		{Name: "default", Host: "127.0.0.1", Port: port, TimeoutS: realProductionTimeoutS},
	}
	begin := time.Now()
	raw, perr := redisop.Call("redis.info", json.RawMessage(`{}`), instances, nil)
	elapsed := time.Since(begin)

	// 方法级：必须是可读的上游超时，且没有结果体。
	if perr == nil {
		t.Fatalf("真实超时后 redis.info 返回成功（超时未生效）：%s", raw)
	}
	if raw != nil {
		t.Fatalf("故障时不得返回结果体：%s", raw)
	}
	if perr.Code != pluginapi.E_UPSTREAM {
		t.Fatalf("错误码=%q，期望 %q（message=%q）", perr.Code, pluginapi.E_UPSTREAM, perr.Message)
	}
	for _, want := range []string{"操作超时（1s）", "已断开 Redis 连接", "timeout_s"} {
		if !strings.Contains(perr.Message, want) {
			t.Fatalf("错误信息 %q 未含统一超时文案片段 %q", perr.Message, want)
		}
	}
	if !strings.Contains(perr.Message, "i/o timeout") && !strings.Contains(perr.Message, "timed out") {
		t.Fatalf("错误信息 %q 未含原生超时原文（i/o timeout / timed out）", perr.Message)
	}
	if strings.Contains(perr.Message, "连接 Redis") {
		t.Fatalf("错误落在建连分支而不是命令超时：%q", perr.Message)
	}
	if strings.Contains(perr.Message, "EOF") || strings.Contains(perr.Message, "connection reset") {
		t.Fatalf("错误是上游中断而不是超时（归因错误）：%q", perr.Message)
	}

	// 命令确实到达了上游（否则「超时」可能只是建连/发送失败）。
	waitForFile(t, received, time.Second, logPath)

	// 时序级：在 1s 生产超时到点返回，远早于替身 5s 的回复。
	timeoutBudget := time.Duration(realProductionTimeoutS) * time.Second
	if elapsed < timeoutBudget {
		t.Fatalf("调用 %s 就返回，短于生产超时 %s：deadline 未生效", elapsed, timeoutBudget)
	}
	if elapsed >= realSlowReplyDelay {
		t.Fatalf("调用 %s 才返回，已跨过替身 %s 的回复时点：等到的不是超时", elapsed, realSlowReplyDelay)
	}
	if _, statErr := os.Stat(replied); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("替身已发出 5s 延迟回复（stat err=%v）：超时失效或等待过久", statErr)
	}

	// 返回时替身必须仍存活：证明确实是「客户端按 deadline 放弃」，而不是测试先杀了进程。
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("超时返回时替身 pid=%d 已不在（超时归因不成立）：%v", pid, err)
	}

	// 连接级：生产必须主动断开连接，由替身读到 EOF（而不是挂住连接）。
	waitForFile(t, closed, 2*time.Second, logPath)
	closedText, err := os.ReadFile(closed)
	if err != nil {
		t.Fatalf("读取客户端断开标志失败：%v", err)
	}
	if strings.Contains(string(closedText), "timeout") {
		t.Fatalf("替身在读超时前未观察到客户端断开：%s", strings.TrimSpace(string(closedText)))
	}

	// 回收级：测试 Kill+Wait 后 PID 必须被回收（无僵尸 / 无残留进程）。
	if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("回收替身子进程失败：%v", err)
	}
	if waitErr := cmd.Wait(); waitErr == nil {
		t.Fatal("替身被 Kill 后 Wait 仍返回 nil（未真杀）")
	}
	waited = true
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("替身 pid=%d 未被回收（kill(pid,0)=%v，期望 ESRCH）", pid, err)
	}

	t.Logf("真实超时证据：慢上游真实子进程 pid=%d，读完 INFO 后延迟 %s 回复；"+
		"生产 timeout_s=%ds 在 %s 到点返回 %s（%q）；返回时上游仍存活且未回复；"+
		"替身随后观察到客户端断开（%s）；Kill+Wait 后 kill(pid,0)=ESRCH",
		pid, realSlowReplyDelay, realProductionTimeoutS, elapsed.Round(time.Millisecond),
		perr.Code, perr.Message, strings.TrimSpace(string(closedText)))
}

// TestRealSlowUpstreamStubProcess 是真实超时用例的慢上游替身：真实 OS 进程监听 TCP，
// 读完生产客户端命令后延迟 5s 才发一条合法 INFO 回复；同时用第二个 goroutine 观察
// 客户端是否到点断开（读到 EOF 即落 closed 标志）。
//
// 普通 go test 不执行（skip）；只有父用例带 KORE_REDIS_REAL_SLOW_STUB=1 重跑本测试
// 二进制时才进入替身分支——替身 PID 就是父用例 Start/Wait 的那个真实子进程。
func TestRealSlowUpstreamStubProcess(t *testing.T) {
	if os.Getenv(realSlowStubEnv) != "1" {
		t.Skip("本用例仅作为真实超时用例的慢上游替身；普通 go test 不执行")
	}
	addr := os.Getenv(realSlowAddrEnv)
	ready := os.Getenv(realSlowReadyEnv)
	received := os.Getenv(realSlowReceivedEnv)
	closed := os.Getenv(realSlowClosedEnv)
	replied := os.Getenv(realSlowRepliedEnv)
	if addr == "" || ready == "" || received == "" || closed == "" || replied == "" {
		fmt.Fprintf(os.Stderr, "慢上游替身缺少环境变量：addr=%q ready=%q received=%q closed=%q replied=%q\n",
			addr, ready, received, closed, replied)
		os.Exit(97)
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "慢上游替身监听 %s 失败：%v\n", addr, err)
		os.Exit(97)
	}
	defer func() { _ = listener.Close() }()
	if err := os.WriteFile(ready, []byte("ready"), 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "慢上游替身写就绪标志失败：%v\n", err)
		os.Exit(97)
	}
	conn, err := listener.Accept()
	if err != nil {
		fmt.Fprintf(os.Stderr, "慢上游替身接受连接失败：%v\n", err)
		os.Exit(97)
	}
	defer func() { _ = conn.Close() }()
	buffer := make([]byte, 4096)
	n, err := conn.Read(buffer)
	if err != nil {
		fmt.Fprintf(os.Stderr, "慢上游替身读取命令失败：%v\n", err)
		os.Exit(97)
	}
	if err := os.WriteFile(received, []byte(fmt.Sprintf("received %d bytes", n)), 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "慢上游替身写已收命令标志失败：%v\n", err)
		os.Exit(97)
	}

	// 连接观察者：客户端到点断开时这里读到 EOF/重置，落 closed 标志。
	// 读截止时间比「延迟回复 + Kill 预算」更长，避免把自身读超时误记成客户端断开。
	go func() {
		_ = conn.SetReadDeadline(time.Now().Add(realSlowReplyDelay + 10*time.Second))
		_, readErr := conn.Read(make([]byte, 1))
		_ = os.WriteFile(closed, []byte(fmt.Sprintf("read-returned: %v", readErr)), 0o600)
	}()

	// 慢上游：5s 后才回复。若生产超时失效，客户端会读到这条合法 INFO 回复。
	time.Sleep(realSlowReplyDelay)
	_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(realSlowReplyPayload), realSlowReplyPayload)
	_ = os.WriteFile(replied, []byte("replied-after-slow-delay"), 0o600)
	// 留出一点时间让父用例回收进程，避免替身提前正常退出。
	time.Sleep(time.Second)
}
