//go:build linux

// 真实 ENOSPC 用例：redisop 是纯 RESP 客户端、不落盘；本插件唯一的生产写入路径是
// plugincfg 配置原子写（config.json：临时文件 → 0600 → fsync → rename）。因此磁盘满
// 的真实注入落在该写路径上：64 KiB tmpfs 内写超大配置，由内核返回真实 ENOSPC。
//
// 挂 64 KiB tmpfs 需要 CAP_SYS_ADMIN，因此父用例用 `unshare -rm` 复跑本测试二进制、
// 只执行子用例；父进程只做环境探测与结论转述，子进程里的断言全是硬失败（不 skip），
// 避免「子进程 skip、父进程 exit 0」的假通过。
package fault

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/pengtang1024/kore-plugin-redis/internal/plugincfg"
)

const (
	// realENOSPCChildDirEnv 把「已在 user+mount 命名空间内」传达给复用的测试二进制：
	// 值为挂了 64 KiB tmpfs 的配置目录。
	realENOSPCChildDirEnv = "KORE_REDIS_REAL_ENOSPC_DIR"

	// realENOSPCTmpfsSize 是 tmpfs 容量：放得下目录项与 0 字节目标文件，
	// 远小于一次配置写入（128 KiB）。
	realENOSPCTmpfsSize = "64k"

	// realENOSPCFloodKiB 是控制组写出的 KiB 数（400 KiB ≫ 64 KiB 限额）。
	realENOSPCFloodKiB = 400
)

// TestRealENOSPCReadableFailure 真实 ENOSPC：64 KiB tmpfs 上，plugincfg 配置写入必须
// 返回可读错误（含 errno 原文 no space left on device + 写入阶段），且原子写失败后
// 目录不残留 config.json 或临时文件。
func TestRealENOSPCReadableFailure(t *testing.T) {
	redisRequireRealFault(t)
	if dir := os.Getenv(realENOSPCChildDirEnv); dir != "" {
		requireRealENOSPCWrite(t, dir)
		return
	}

	unshare := redisRequireBin(t, "unshare",
		"复现命令 `unshare -rm sh -c 'mount -t tmpfs -o size=64k tmpfs <dir> && dd if=/dev/zero of=<dir>/x bs=1024 count=400'`")
	sh := redisRequireBin(t, "sh",
		"复现命令 `sh -c 'dd if=/dev/zero of=/dev/full bs=1024 count=1'`")
	binary, err := os.Executable()
	if err != nil {
		t.Fatalf("定位测试二进制失败：%v", err)
	}
	dir := t.TempDir()

	// 环境探测：同一命名空间里挂 64 KiB tmpfs 并写 400 KiB，必须拿到内核 ENOSPC。
	// 不具备 user namespace / tmpfs 限额的宿主在这里 skip，并打印可复现命令与原文。
	flood := fmt.Sprintf("%d", realENOSPCFloodKiB)
	probe := `mount -t tmpfs -o size=` + realENOSPCTmpfsSize + ` tmpfs "$1" || exit 97
dd if=/dev/zero of="$1/probe.bin" bs=1024 count=` + flood + `
status=$?
rm -f "$1/probe.bin"
exit $status`
	probeOut, probeErr := exec.Command(unshare, "-rm", sh, "-c", probe, "sh", dir).CombinedOutput()
	if probeErr == nil || !strings.Contains(string(probeOut), "No space left on device") {
		redisSkipRealFault(t, fmt.Sprintf(
			"不可用环境：user+mount 命名空间或 tmpfs 限额不可用（退出：%v；原文：%s）；"+
				"复现命令 `unshare -rm sh -c 'mount -t tmpfs -o size=%s tmpfs <dir> && dd if=/dev/zero of=<dir>/x bs=1024 count=%s'`",
			probeErr, lastLine(string(probeOut)), realENOSPCTmpfsSize, flood))
	}

	// 子用例：同一二进制在新命名空间内只跑本用例，断言落在生产配置写路径上。
	child := `mount -t tmpfs -o size=` + realENOSPCTmpfsSize + ` tmpfs "$1" || exit 97
exec "$2" -test.run="^TestRealENOSPCReadableFailure$" -test.v -test.timeout=120s`
	cmd := exec.Command(unshare, "-rm", sh, "-c", child, "sh", dir, binary)
	cmd.Env = append(os.Environ(), realFaultGate+"=1", realENOSPCChildDirEnv+"="+dir)
	childOut, childErr := cmd.CombinedOutput()
	if childErr != nil {
		t.Fatalf("真实 ENOSPC 子用例失败（退出 %v）：\n%s", childErr, childOut)
	}
	if !strings.Contains(string(childOut), "真实 ENOSPC 证据") {
		t.Fatalf("子用例退出 0 但没有 ENOSPC 证据标记（skip 不等于通过）：\n%s", childOut)
	}
	for _, line := range strings.Split(string(childOut), "\n") {
		if strings.Contains(line, "证据") {
			t.Logf("子用例证据：%s", strings.TrimSpace(line))
		}
	}
	t.Logf("真实 ENOSPC 父进程核对：子用例在 unshare -rm 命名空间内 exit 0 且带证据标记；末行：%s",
		lastLine(string(childOut)))
}

// requireRealENOSPCWrite 是命名空间内的子用例：在已挂 64 KiB tmpfs 的目录上走真实
// 配置写路径（plugincfg.Store.Write），断言内核 ENOSPC 被读成可读错误且无半写残留。
func requireRealENOSPCWrite(t *testing.T, dir string) {
	t.Helper()

	// 证据 0：目录容量确实是 64 KiB（tmpfs 限额已生效，不是普通目录）。
	var stat syscall.Statfs_t
	if err := syscall.Statfs(dir, &stat); err != nil {
		t.Fatalf("statfs %s 失败：%v", dir, err)
	}
	totalBytes := stat.Blocks * uint64(stat.Bsize)
	if totalBytes == 0 || totalBytes > 128<<10 {
		t.Fatalf("配置目录容量 = %d 字节，期望 ≤128 KiB 的 tmpfs 限额（限额未生效）", totalBytes)
	}

	// 证据 1：控制组——内核对本目录的 400 KiB 写入真的返回 ENOSPC。
	probePath := filepath.Join(dir, "kernel-probe.bin")
	writeErr := os.WriteFile(probePath, make([]byte, realENOSPCFloodKiB<<10), 0o600)
	_ = os.Remove(probePath)
	if !errors.Is(writeErr, syscall.ENOSPC) {
		t.Fatalf("控制组：写 %d KiB 未返回 ENOSPC，而是 %v", realENOSPCFloodKiB, writeErr)
	}

	// 证据 2：生产配置写路径。128 KiB 配置值触发内核 ENOSPC，错误必须可读且保留 errno。
	store := plugincfg.NewStore(dir)
	payload := json.RawMessage(`{"blob":"` + strings.Repeat("x", 128<<10) + `"}`)
	writeErr = store.Write(payload)
	if writeErr == nil {
		t.Fatal("tmpfs 已满但 plugincfg.Store.Write 返回成功（静默成功）")
	}
	if !errors.Is(writeErr, syscall.ENOSPC) {
		t.Fatalf("配置写入错误 %v 未保留 ENOSPC（errors.Is=false）", writeErr)
	}
	if !strings.Contains(writeErr.Error(), "写临时配置文件") {
		t.Fatalf("错误信息 %q 未标明写入阶段", writeErr.Error())
	}
	if !strings.Contains(writeErr.Error(), "no space left on device") {
		t.Fatalf("错误信息 %q 未含 errno 原文 no space left on device", writeErr.Error())
	}

	// 证据 3：无半写——原子写失败后不留 config.json，也不留 .config-*.tmp。
	if _, err := os.Stat(filepath.Join(dir, plugincfg.ConfigFileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("写入失败后仍残留 %s（半写）：stat err=%v", plugincfg.ConfigFileName, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("读取配置目录失败：%v", err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("写入失败后目录仍有残留：%v", names)
	}

	t.Logf("真实 ENOSPC 证据：tmpfs 容量 %d 字节；控制组 %d KiB 写入 → ENOSPC；"+
		"plugincfg.Store.Write 返回 %q（errors.Is(ENOSPC)=true）；config.json 未创建、临时文件残留 0 项",
		totalBytes, realENOSPCFloodKiB, writeErr.Error())
}
