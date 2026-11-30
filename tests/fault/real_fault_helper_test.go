//go:build linux

// 真实故障套件（task-120）的公共夹具：环境门控、skip 打印、真实 RESP 调用与子进程同步。
//
// 三类真实注入都由 KORE_REAL_FAULT=1 门控：未开启时 `go test ./tests/fault/...` 只跑
// 进程内合成用例，真实用例打印 skip 原因（含可复现命令）后跳过——skip 不是通过，
// 真实注入由 `KORE_REAL_FAULT=1 go test -count=1 ./tests/fault/...` 单独验收。
package fault

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/pengtang1024/kore-plugin-redis/internal/redisop"
	"github.com/pengtang1024/kore/pkg/pluginapi"
)

const (
	// realFaultGate 是真实故障套件的环境门控：只有值为 "1" 时才真正注入。
	realFaultGate = "KORE_REAL_FAULT"

	// realCallBudget 是注入故障后等待方法收敛的上限：故障方法必须返回，不能挂住。
	realCallBudget = 15 * time.Second
)

// redisRequireRealFault 检查门控；未开启时 skip 并打印原因。
// 原因用 fmt.Printf 主动打印：不加 -v 的 `go test` 不显示 Skip 消息，门控跳过必须在
// 默认输出里可见——否则「静默跳过」和「真的通过」在日志上无法区分。
func redisRequireRealFault(t *testing.T) {
	t.Helper()
	if os.Getenv(realFaultGate) == "1" {
		return
	}
	reason := fmt.Sprintf(
		"环境门控未开启：只有 %s=1 才运行真实故障用例；当前 %s=%q（默认 go test 不碰真实子进程/真实内核 ENOSPC/docker 容器）",
		realFaultGate, realFaultGate, os.Getenv(realFaultGate))
	fmt.Printf("[SKIP] %s: %s\n", t.Name(), reason)
	t.Skip(reason)
}

// redisSkipRealFault 打印 skip 原因（含复现命令与原始输出）并跳过当前用例。
func redisSkipRealFault(t *testing.T, reason string) {
	t.Helper()
	fmt.Printf("[SKIP] %s: %s\n", t.Name(), reason)
	t.Skip(reason)
}

// redisRequireBin 返回 PATH 中的可执行文件绝对路径；缺失时 skip 并打印复现命令。
func redisRequireBin(t *testing.T, name, hint string) string {
	t.Helper()
	path, err := exec.LookPath(name)
	if err != nil {
		redisSkipRealFault(t, fmt.Sprintf("不可用环境：PATH 中无 %s（%v）；%s", name, err, hint))
	}
	return path
}

// lastLine 取命令输出的最后一行，避免大段原文刷屏。
func lastLine(text string) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	return lines[len(lines)-1]
}

// freeTCPPort 取一个当前空闲的 127.0.0.1 TCP 端口。
func freeTCPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("申请空闲端口失败：%v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatalf("释放探测端口失败：%v", err)
	}
	return port
}

// redisCallOutcome 是一次方法调用的返回：协议结果与错误二选一。
type redisCallOutcome struct {
	raw  json.RawMessage
	perr *pluginapi.Error
}

// callRedisAsync 在 goroutine 里跑一次 redisop.Call（exec 传 nil → 生产 RESP Client）。
func callRedisAsync(method, params string, instances []redisop.InstanceConfig) <-chan redisCallOutcome {
	out := make(chan redisCallOutcome, 1)
	go func() {
		raw, perr := redisop.Call(method, json.RawMessage(params), instances, nil)
		out <- redisCallOutcome{raw: raw, perr: perr}
	}()
	return out
}

// awaitRedisCall 在预算内收结果；超时即失败（故障注入后方法必须收敛）。
func awaitRedisCall(t *testing.T, out <-chan redisCallOutcome) redisCallOutcome {
	t.Helper()
	select {
	case outcome := <-out:
		return outcome
	case <-time.After(realCallBudget):
		t.Fatalf("故障注入后方法在 %s 内未返回（挂住）", realCallBudget)
		return redisCallOutcome{}
	}
}

// waitForFile 等在预算内出现指定文件：子进程替身用就绪/已收命令标志同步，避免 sleep
// 猜测。超时即失败，并把子进程日志末行带进错误，便于定位替身为什么没起来。
func waitForFile(t *testing.T, path string, budget time.Duration, logPath string) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	logText := ""
	if logPath != "" {
		if data, err := os.ReadFile(logPath); err == nil {
			logText = lastLine(string(data))
		}
	}
	t.Fatalf("等待子进程标志文件 %s 超时（%s）；子进程日志末行：%s", path, budget, logText)
}
