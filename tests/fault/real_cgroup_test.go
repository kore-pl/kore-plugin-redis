//go:build linux

// 真实 cgroup OOM 用例：systemd-run --user --scope -p MemoryMax=32M 把替身上游关进
// 32 MiB 的 cgroup；替身是真实 OS 进程——监听真实 TCP、收到生产客户端命令后申请并
// 触碰 128 MiB，由内核 OOM killer 以 SIGKILL 终止；生产 RESP 客户端读到上游中断
// （EOF / 连接重置）返回可读 E_UPSTREAM，无结果体。
//
// 取证四层：
//   - 限额级：替身在 scope 内读 /sys/fs/cgroup/.../memory.max == 33554432、swap.max == 0；
//   - 内核级：systemd-run 的 WaitStatus.Signaled()==true 且 Signal()==SIGKILL；
//   - 方法级：redisop.Call 返回 E_UPSTREAM + 原生传输错误原文，无结果体，不落超时分支；
//   - 清理级：--collect 后 transient unit 无残留（LoadState=not-found、无同前缀 scope），
//     替身进程已回收（kill(pid,0)=ESRCH）。
//
// 环境不具备（无 systemd-run / 无 python3 / 无 user bus / MemoryMax 不生效）时先 probe，
// 不可用则 skip 并打印复现命令与原文；probe 通过后的实跑失败一律 FAIL——不拿 skip
// 冒充通过，也不把「未限额的正常退出」当 OOM。
package fault

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pengtang1024/kore-plugin-redis/internal/redisop"
	"github.com/pengtang1024/kore/pkg/pluginapi"
)

const (
	// realCgroupMemoryMax 是 scope 的内存上限（内核按 MiB 计，28 MiB 不足以容纳
	// redis-server / 替身的分配，故用 32M 与 ADR-0070 的 waf 口径一致）。
	realCgroupMemoryMax = "32M"
	// realCgroupMaxBytes 是 MemoryMax=32M 在 scope 内 memory.max 的字节值。
	realCgroupMaxBytes = "33554432"
	// realCgroupUnitPrefix 是本用例建的 transient scope 前缀（无残留核对用）。
	// 与 newFaultScopeUnit 共用同一前缀，保证「命名改了、残留核对仍指着真实单元」；
	// 若两边脱钩，残留断言会扫空而变成永远通过——那是放宽判据，绝对不允许。
	realCgroupUnitPrefix = faultScopeUnitPrefix

	// realCgroupReadyBudget 是替身就绪（监听 + 写限额证据）的上限。
	realCgroupReadyBudget = 10 * time.Second
	// realCgroupCallTimeoutS 是生产客户端超时：远大于 OOM 触发时间，避免把
	// 「客户端超时」误当成 OOM 证据。
	realCgroupCallTimeoutS = 10
)

// cgroupProbeCode 在 scope 内打印自身 cgroup 的 memory.max / memory.swap.max：
// 只有这两个值真的被 systemd-run 写进限额，才允许进入真实 OOM 断言。
const cgroupProbeCode = `cg="/sys/fs/cgroup"+[l.split(":")[2] for l in open("/proc/self/cgroup") if l.startswith("0::")][0].strip()
print("memory.max="+open(cg+"/memory.max").read().strip(),"memory.swap.max="+open(cg+"/memory.swap.max").read().strip())`

// cgroupOOMStubCode 是 OOM 替身：先把自身 cgroup 限额写进 ready 文件（父进程核对），
// 再监听 TCP、接受生产客户端连接并读完命令，最后申请并触碰 128 MiB 触发真实 OOM。
// 若限额未生效，分配会成功并写 survived 标志——父用例据此判 FAIL，而不是静默通过。
const cgroupOOMStubCode = `import socket,sys
port=int(sys.argv[1]);ready=sys.argv[2]
cg="/sys/fs/cgroup"+[l.split(":")[2] for l in open("/proc/self/cgroup") if l.startswith("0::")][0].strip()
mem=open(cg+"/memory.max").read().strip();swp=open(cg+"/memory.swap.max").read().strip()
s=socket.socket();s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1);s.bind(("127.0.0.1",port));s.listen(1)
f=open(ready,"w");f.write("memory.max=%s memory.swap.max=%s\n"%(mem,swp));f.close()
c,_=s.accept();c.recv(65536)
x=bytearray(134217728)
for i in range(0,len(x),4096):x[i]=1
open(ready+".survived","w").write("survived")`

// TestRealCgroupOOMReadableFailure 真实 cgroup OOM：32 MiB scope 内替身上游被内核
// OOM SIGKILL，生产 redis.info 返回可读 E_UPSTREAM + 原生传输错误原文，无结果体；
// 结束后 transient scope 无残留、替身进程已回收。
func TestRealCgroupOOMReadableFailure(t *testing.T) {
	redisRequireRealFault(t)
	probeRealCgroupOOM(t)

	python := redisRequireBin(t, "python3",
		"复现命令 `systemd-run --user --scope --collect -p MemoryMax=32M -p MemorySwapMax=0 python3 -c 'x=bytearray(134217728)'`")
	dir := t.TempDir()
	port := freeTCPPort(t)
	ready := filepath.Join(dir, "oom.ready")
	survived := ready + ".survived"
	logPath := filepath.Join(dir, "oom.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("创建子进程日志失败：%v", err)
	}
	defer func() { _ = logFile.Close() }()

	unit := newFaultScopeUnit("oom")
	registerFaultScopeCleanup(t, unit)
	args := cgroupRunArgs(unit, python, "-c", cgroupOOMStubCode, strconv.Itoa(port), ready)
	cmd := exec.Command("systemd-run", args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动真实 cgroup scope 失败：%v", err)
	}
	waited := false
	t.Cleanup(func() {
		if waited {
			// 正常路径走完（Wait 已收），只需清 failed 记账。
			resetFailedFaultScope(unit)
			return
		}
		_ = exec.Command("systemctl", "--user", "stop", unit).Run()
		// stop 只停单元、不清 failed 记账：OOM 产物必须 reset-failed 才算收干净。
		resetFailedFaultScope(unit)
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	})

	// 就绪证据：替身已在 scope 内监听，并把它看到的限额写进 ready 文件。
	waitForFile(t, ready, realCgroupReadyBudget, logPath)
	readyText, err := os.ReadFile(ready)
	if err != nil {
		t.Fatalf("读取 cgroup 限额证据失败：%v", err)
	}
	maxValue, swapValue := cgroupValues(string(readyText))
	if maxValue != realCgroupMaxBytes {
		t.Fatalf("scope 内 memory.max=%q，期望 %q（证据：%s）", maxValue, realCgroupMaxBytes, strings.TrimSpace(string(readyText)))
	}
	if swapValue != "0" {
		t.Fatalf("scope 内 memory.swap.max=%q，期望 0（证据：%s）", swapValue, strings.TrimSpace(string(readyText)))
	}

	pid := cmd.Process.Pid
	if pid <= 0 {
		t.Fatal("cgroup 替身没有有效 PID")
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("cgroup 替身 pid=%d 启动后不可见：%v", pid, err)
	}

	instances := []redisop.InstanceConfig{
		{Name: "default", Host: "127.0.0.1", Port: port, TimeoutS: realCgroupCallTimeoutS},
	}
	begin := time.Now()
	raw, perr := redisop.Call("redis.info", json.RawMessage(`{}`), instances, nil)
	elapsed := time.Since(begin)

	// 内核级：替身被 SIGKILL（OOM killer）终止，而不是正常退出。
	waitErr := cmd.Wait()
	waited = true
	status := requireKilledBySIGKILL(t, waitErr)
	_ = status
	if _, statErr := os.Stat(survived); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("替身在 32 MiB scope 内完成了 128 MiB 分配（限额未生效，stat err=%v）", statErr)
	}

	// 方法级：必须是可读的上游中断，且没有结果体。
	if perr == nil {
		t.Fatalf("上游被 OOM 杀死后 redis.info 返回成功（静默成功）：%s", raw)
	}
	if raw != nil {
		t.Fatalf("故障时不得返回结果体：%s", raw)
	}
	if perr.Code != pluginapi.E_UPSTREAM {
		t.Fatalf("错误码=%q，期望 %q（message=%q）", perr.Code, pluginapi.E_UPSTREAM, perr.Message)
	}
	if !strings.Contains(perr.Message, "INFO 失败") {
		t.Fatalf("错误信息 %q 未标明 INFO 失败（不是命令级上游中断路径）", perr.Message)
	}
	if !strings.Contains(perr.Message, "EOF") &&
		!strings.Contains(perr.Message, "connection reset") &&
		!strings.Contains(perr.Message, "broken pipe") {
		t.Fatalf("错误信息 %q 未含原生传输中断原文（EOF / connection reset / broken pipe）", perr.Message)
	}
	if strings.Contains(perr.Message, "i/o timeout") || strings.Contains(perr.Message, "超时") {
		t.Fatalf("错误落在超时分支而不是上游中断（归因错误）：%q", perr.Message)
	}

	// 清理级：--collect 后无残留 scope；替身进程已回收。
	requireNoCgroupScopeResidue(t, unit)
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("替身 pid=%d 未被回收（kill(pid,0)=%v，期望 ESRCH）", pid, err)
	}

	t.Logf("真实 cgroup OOM 证据：scope %s 内 memory.max=%s memory.swap.max=%s；"+
		"替身 pid=%d 在 128 MiB 分配时被内核 SIGKILL；生产 redis.info 在 %s 返回 %s（%q）；"+
		"结果体为空；transient scope 无残留；kill(pid,0)=ESRCH",
		unit, maxValue, swapValue, pid, elapsed.Round(time.Millisecond), perr.Code, perr.Message)
}

// probeRealCgroupOOM 确认 user bus 可用、scope 能建、MemoryMax=32M/MemorySwapMax=0
// 真实写进 cgroup；任一不满足就 skip 并打印复现命令与原文（不把环境缺失当通过）。
func probeRealCgroupOOM(t *testing.T) {
	t.Helper()
	redisRequireBin(t, "systemd-run",
		"复现命令 `systemd-run --user --scope --collect -p MemoryMax=32M -p MemorySwapMax=0 --unit=kore-cg-probe sh -c 'cat /sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)/memory.max'`（需 user bus 与 cgroup v2）")
	python := redisRequireBin(t, "python3",
		"复现命令 `systemd-run --user --scope --collect -p MemoryMax=32M -p MemorySwapMax=0 python3 -c 'x=bytearray(134217728)'`")

	unit := newFaultScopeUnit("probe")
	registerFaultScopeCleanup(t, unit)
	args := cgroupRunArgs(unit, python, "-c", cgroupProbeCode)
	out, err := exec.Command("systemd-run", args...).CombinedOutput()
	command := "systemd-run " + strings.Join(args, " ")
	if err != nil {
		_ = exec.Command("systemctl", "--user", "stop", unit).Run()
		redisSkipRealFault(t, fmt.Sprintf(
			"不可用环境：systemd-run --user --scope 启动失败（命令：`%s`；退出：%v；原文：%s）",
			command, err, lastLine(string(out))))
	}
	maxValue, swapValue := cgroupValues(string(out))
	if maxValue != realCgroupMaxBytes || swapValue != "0" {
		_ = exec.Command("systemctl", "--user", "stop", unit).Run()
		redisSkipRealFault(t, fmt.Sprintf(
			"不可用环境：scope 内 memory.max=%q memory.swap.max=%q，期望 %q/0（命令：`%s`；原文：%s）",
			maxValue, swapValue, realCgroupMaxBytes, command, lastLine(string(out))))
	}
}

// cgroupRunArgs 拼出「32 MiB、禁 swap、--collect」的 user scope 启动参数。
func cgroupRunArgs(unit, program string, programArgs ...string) []string {
	args := []string{
		"--user", "--quiet", "--scope", "--collect",
		"-p", "MemoryMax=" + realCgroupMemoryMax,
		"-p", "MemorySwapMax=0",
		"--unit=" + unit,
		program,
	}
	return append(args, programArgs...)
}

// cgroupValues 从 "memory.max=... memory.swap.max=..." 文本里取两个限额值。
func cgroupValues(text string) (string, string) {
	values := make(map[string]string, 4)
	for _, field := range strings.Fields(text) {
		if key, value, ok := strings.Cut(field, "="); ok {
			values[key] = value
		}
	}
	return values["memory.max"], values["memory.swap.max"]
}

// requireKilledBySIGKILL 断言 systemd-run（payload 已 exec 成替身进程）的退出状态
// 是「被 SIGKILL 信号终止」，返回内核 WaitStatus 供日志使用。
func requireKilledBySIGKILL(t *testing.T, waitErr error) syscall.WaitStatus {
	t.Helper()
	if waitErr == nil {
		t.Fatal("cgroup 替身正常退出（OOM 未触发），不能当作 cgroup 超限证据")
	}
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) {
		t.Fatalf("cgroup 替身退出错误 %v 不是 *exec.ExitError", waitErr)
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok {
		t.Fatalf("cgroup 替身状态不是 syscall.WaitStatus：%T", exitErr.Sys())
	}
	if !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("cgroup 替身终止状态 = %v（signaled=%v），期望 SIGKILL", status, status.Signaled())
	}
	return status
}

// requireNoCgroupScopeResidue 断言 --collect 的 transient scope 已被 systemd 回收：
// LoadState=not-found，且同前缀 scope 列表为空。保留窗口给 systemd 异步 GC，超时即残留。
func requireNoCgroupScopeResidue(t *testing.T, unit string) {
	t.Helper()
	const budget = 3 * time.Second
	deadline := time.Now().Add(budget)
	last := ""
	for time.Now().Before(deadline) {
		out, err := exec.Command("systemctl", "--user", "show", unit, "-p", "LoadState", "--value").CombinedOutput()
		last = strings.TrimSpace(string(out))
		if err != nil || last == "not-found" || last == "" {
			listOut, listErr := exec.Command("systemctl", "--user", "list-units", "--all",
				"--no-legend", "--plain", realCgroupUnitPrefix+"*").CombinedOutput()
			if listErr == nil {
				// 只认本进程的单元：同前缀的并发跑不该由本用例判红，但本进程的
				// 残留一条都不能放过（比原先「全前缀非空即红」更精确，不是放宽）。
				for _, line := range strings.Split(strings.TrimSpace(string(listOut)), "\n") {
					if strings.Contains(line, fmt.Sprintf("-%d-", os.Getpid())) && strings.TrimSpace(line) != "" {
						t.Fatalf("transient scope 已回收但本进程同前缀 scope 仍有残留：\n%s", line)
					}
				}
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("transient scope %s 在 %s 后仍残留（LoadState=%q）；--collect 未生效", unit, budget, last)
}
