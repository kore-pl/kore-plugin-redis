//go:build linux

// 真实 cgroup 内存软限用例：资源红线是目标，不是斩杀线。
//
// 旧实现用 systemd 瞬时 scope 施加 MemoryMax=32M + MemorySwapMax=0，让上游替身撞上
// 硬限被内核 memcg OOM 杀死，并断言 SIGKILL / oom_kill≥1。这与「被动被杀在任何情况下
// 都不允许」冲突，已整体重写。
//
// 新实现只施加 memory.high 软限（公共基础设施见 cgroup_softlimit_test.go）：
//  1. 在当前进程所属 cgroup 的可写祖先上直接建委派子树（不经 systemd），
//     memory.max / memory.swap.max 显式钉在 max——内核没有可执行的斩杀线；
//  2. 启动器 shell 先把自身 pid 登记进子树，再把软限设为「当前用量 + 4 MiB」，
//     最后 exec python3 跑真实 RESP 替身；替身启动即分配并触碰约 8 MiB，必然越过
//     软限被节流，但不会被杀；
//  3. 观测到 memory.events.high ≥1 后把软限升到 64 MiB（仍只写 memory.high），
//     让生产调用正常完成；
//  4. 生产 redisop.Info 照常执行，断言解析出的版本正确，且 high ≥1、oom / oom_kill
//     恒为 0、替身进程存活、结束后无残留 cgroup pid。
//
// 依赖 cgroup v2 + 已委派 memory 控制器的祖先；环境不具备时 skip 并打印原因。
// 真实注入仍由 KORE_REAL_FAULT=1 门控，单独验收命令：
// `KORE_REAL_FAULT=1 go test -count=1 -run TestRealCgroup ./tests/fault/`
package fault

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pengtang1024/kore-plugin-redis/internal/redisop"
)

const (
	// cgroupSoftHeadroom 是软限余量：python 解释器启动就会越过它，必然触发高水位
	// 节流，但 memory.high 不会杀进程。
	cgroupSoftHeadroom = 4 << 20
	// cgroupRelaxedHigh 是观测到高水位后放开到的软限：给生产调用足够空间完成，
	// 同时保持「非 max」，让软限事实在 memory.events 里留痕。
	cgroupRelaxedHigh = 64 << 20

	// realCgroupReadyBudget 是替身就绪（监听 + 写完 READY）的上限。
	realCgroupReadyBudget = 30 * time.Second
	// realCgroupCallTimeoutS 是生产客户端超时：软限已放开，10s 足够完成 INFO。
	realCgroupCallTimeoutS = 10

	// realCgroupStubVersion 是替身 INFO 上报的版本，用于核对生产解析结果。
	realCgroupStubVersion = "7.0.0"
)

// cgroupRESPStubCode 是真实 RESP 替身：进程启动即分配并触碰约 8 MiB（越过软限被
// 节流但不会被杀），写 READY 标志后监听 TCP，按最小 RESP 协议应答 INFO/PING。
// 应答完一个连接后继续 accept，保持存活，直到父用例 SIGTERM 回收。
const cgroupRESPStubCode = `import socket, sys

port = int(sys.argv[1])
ready = sys.argv[2]
version = sys.argv[3]

payload = bytearray(8 * 1024 * 1024)
for offset in range(0, len(payload), 4096):
    payload[offset] = 1

info = "\r\n".join([
    "# Server",
    "redis_version:" + version,
    "redis_mode:standalone",
    "tcp_port:%d" % port,
    "uptime_in_seconds:42",
    "# Clients",
    "connected_clients:1",
    "# Memory",
    "used_memory_human:8.00M",
    "used_memory_peak_human:8.00M",
    "maxmemory_human:0B",
    "# Stats",
    "total_connections_received:1",
    "total_commands_processed:1",
    "keyspace_hits:0",
    "keyspace_misses:0",
    "# Persistence",
    "rdb_last_save_time:1700000000",
    "aof_enabled:0",
    "# Keyspace",
    "db0:keys=1,expires=0,avg_ttl=0",
    "",
]).encode()

server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("127.0.0.1", port))
server.listen(4)

with open(ready, "w") as handle:
    handle.write("READY\n")
sys.stdout.write("READY\n")
sys.stdout.flush()


def read_command(stream):
    header = stream.readline()
    if not header:
        return None
    if not header.startswith(b"*"):
        return []
    count = int(header[1:].strip())
    args = []
    for _ in range(count):
        size_line = stream.readline()
        if not size_line:
            return None
        size = int(size_line[1:].strip())
        args.append(stream.read(size + 2)[:size])
    return args


while True:
    conn, _ = server.accept()
    stream = conn.makefile("rb")
    while True:
        args = read_command(stream)
        if args is None:
            break
        name = args[0].upper() if args else b""
        if name == b"INFO":
            conn.sendall(b"$%d\r\n" % len(info) + info + b"\r\n")
        elif name == b"PING":
            conn.sendall(b"+PONG\r\n")
        elif name == b"QUIT":
            conn.sendall(b"+OK\r\n")
            break
        else:
            conn.sendall(b"+OK\r\n")
    stream.close()
    conn.close()
`

// writeCgroupLauncher 写启动器 shell：先把自身 pid 登记进委派子树，再把 memory.high
// 设为「当前用量 + 4 MiB」（若尚未设置），最后 exec python3 跑 RESP 替身。
// 登记发生在 exec 之前，因此替身从第一行代码起就在软限内。
func writeCgroupLauncher(t *testing.T, dir, cgroupDir, python3, stub string, port int, ready, version string) string {
	t.Helper()
	body := fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$$" > %s
if [ "$(cat %s)" = "max" ]; then
  cur=$(cat %s)
  echo $((cur + %d)) > %s
fi
exec %s %s %d %s %s
`, quoteShellArg(filepath.Join(cgroupDir, "cgroup.procs")),
		quoteShellArg(filepath.Join(cgroupDir, "memory.high")),
		quoteShellArg(filepath.Join(cgroupDir, "memory.current")),
		cgroupSoftHeadroom,
		quoteShellArg(filepath.Join(cgroupDir, "memory.high")),
		quoteShellArg(python3),
		quoteShellArg(stub),
		port,
		quoteShellArg(ready),
		quoteShellArg(version))
	return writeExecutable(t, filepath.Join(dir, "launch-cgroup-stub"), body)
}

// TestRealCgroupMemoryHighSoftLimit 真实 cgroup 内存软限（RESP 上游路径）：
// 委派子树内先收紧 memory.high，观测到节流后放开到 64 MiB；生产 redis.info 照常
// 执行。断言内核高水位节流真的发生、oom / oom_kill 恒为 0、替身存活且版本可解析。
func TestRealCgroupMemoryHighSoftLimit(t *testing.T) {
	redisRequireRealFault(t)
	python3 := redisRequireBin(t, "python3", "复现命令 `python3 <RESP 替身>`（真实软限用例需要一个 python3 解释器）")
	cgroupDir := createFaultCgroup(t, "redis")

	dir := t.TempDir()
	port := freeTCPPort(t)
	ready := filepath.Join(dir, "stub.ready")
	logPath := filepath.Join(dir, "stub.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("创建替身日志失败：%v", err)
	}
	defer func() { _ = logFile.Close() }()

	stub := writeExecutable(t, filepath.Join(dir, "resp_stub.py"), cgroupRESPStubCode)
	launcher := writeCgroupLauncher(t, dir, cgroupDir, python3, stub, port, ready, realCgroupStubVersion)

	cmd := exec.Command(launcher)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("启动 cgroup 软限替身失败：%v", err)
	}
	pid := cmd.Process.Pid
	waited := false
	stopStub := func() {
		if waited {
			return
		}
		stopPluginGracefully(t, cmd)
		waited = true
	}
	t.Cleanup(stopStub)

	// 就绪证据：替身已在子树内分配并监听。
	waitForFile(t, ready, realCgroupReadyBudget, logPath)

	// 内核事实：软限真的触发（节流 / 回收），但没有任何 OOM 斩杀。
	events := waitCgroupHigh(t, cgroupDir, 1, realCgroupReadyBudget)

	// 软限触发时替身必须仍然存活：节流不得演变成被动斩杀。
	requireProcessAlive(t, pid, readTextFile(logPath))

	// 观测到高水位后放开软限（只写 memory.high，仍无硬限），让生产调用完成。
	writeMemoryHigh(t, cgroupDir, cgroupRelaxedHigh)

	instances := []redisop.InstanceConfig{
		{Name: "default", Host: "127.0.0.1", Port: port, TimeoutS: realCgroupCallTimeoutS},
	}
	begin := time.Now()
	raw, perr := redisop.Call("redis.info", json.RawMessage(`{}`), instances, nil)
	elapsed := time.Since(begin)
	if perr != nil {
		t.Fatalf("软限节流下 redis.info 失败（应正常返回）：%s（%q）；替身日志：%s",
			perr.Code, perr.Message, readTextFile(logPath))
	}
	var info redisop.InfoResult
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatalf("解析 redis.info 结果失败：%v；raw=%s", err, raw)
	}
	if info.Server.Version != realCgroupStubVersion {
		t.Fatalf("INFO 解析版本=%q，期望 %q；raw=%s", info.Server.Version, realCgroupStubVersion, raw)
	}

	// 生产调用结束后复核内核计数：终态不得出现任何 OOM 事件。
	events = readCgroupEvents(t, cgroupDir)
	if events.High < 1 {
		t.Fatalf("memory.events high=%d，期望 ≥1（软限未触发，用例没有验证到节流）\n%s", events.High, events.raw)
	}
	if events.OOM != 0 || events.OOMKill != 0 {
		t.Fatalf("软限期间出现 OOM 事件（违反资源红线）：oom=%d oom_kill=%d\n%s",
			events.OOM, events.OOMKill, events.raw)
	}
	if maxValue := readTextFile(filepath.Join(cgroupDir, "memory.max")); maxValue != "max" {
		t.Fatalf("memory.max=%q，期望 max（软限用例不得设置硬限）", maxValue)
	}

	// 收尾：SIGTERM 回收替身，确认进程已回收、子树无残留 pid。
	stopStub()
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("替身 pid=%d 未被回收（kill(pid,0)=%v，期望 ESRCH）", pid, err)
	}
	if !waitCgroupEmpty(cgroupDir, 2*time.Second) {
		t.Fatalf("替身结束后子树仍有残留进程：%v", cgroupPids(cgroupDir))
	}

	t.Logf("软限事实：memory.high=%s high=%d（节流次数）max=%d oom=%d oom_kill=%d；"+
		"替身 pid=%d 存活并应答 INFO；生产 redis.info 在 %s 解析出版本 %q；子树无残留进程",
		readTextFile(filepath.Join(cgroupDir, "memory.high")), events.High, events.Max,
		events.OOM, events.OOMKill, pid, elapsed.Round(time.Millisecond), info.Server.Version)
}

// readTextFile 读取小文本文件并去空白；失败返回空串（仅用于日志与证据打印）。
func readTextFile(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

// writeExecutable 写出可执行文件（启动器需要 exec 位，替身脚本仅被解释器读取）。
func writeExecutable(t *testing.T, path, body string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("写文件 %s 失败：%v", path, err)
	}
	return path
}

// quoteShellArg 把路径单引号转义，嵌入 sh 命令时保持字面量。
func quoteShellArg(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}
