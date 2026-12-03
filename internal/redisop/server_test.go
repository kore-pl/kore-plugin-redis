package redisop

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pengtang1024/kore/pkg/pluginapi"
)

// writeFakeSystemctl 生成一个按状态文件回读的假 systemctl。
func writeFakeSystemctl(t *testing.T, dir string) string {
	t.Helper()
	script := `#!/bin/sh
case "$1" in
is-active) cat "` + dir + `/active" ;;
is-enabled) cat "` + dir + `/enabled" ;;
list-unit-files) cat "` + dir + `/units" ;;
*) exit 0 ;;
esac
`
	path := filepath.Join(dir, "systemctl")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatalf("写假 systemctl: %v", err)
	}
	return path
}

// setState 写入回读状态文件。
func setState(t *testing.T, dir, name, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(value+"\n"), 0o644); err != nil {
		t.Fatalf("写状态 %s: %v", name, err)
	}
}

// serverInstances 构造只含一个显式 unit 的实例表。
func serverInstances(unit string) []InstanceConfig {
	return []InstanceConfig{{Name: "default", SystemdUnit: unit}}
}

// installTestRuntime 注入测试用生命周期配置，结束时恢复。
func installTestRuntime(t *testing.T, runtime ServerRuntime) {
	t.Helper()
	SetServerRuntime(runtime)
	t.Cleanup(func() { SetServerRuntime(ServerRuntime{}) })
}

func TestLifecycleActionsMapToActions(t *testing.T) {
	cases := []struct {
		method   string
		wantID   string
		readBack string
	}{
		{"redis.server.start", "systemctl-start", "active"},
		{"redis.server.stop", "systemctl-stop", "inactive"},
		{"redis.server.restart", "systemctl-restart", "active"},
		{"redis.server.reload", "systemctl-reload", "active"},
		{"redis.server.enable", "systemctl-enable", "enabled"},
		{"redis.server.disable", "systemctl-disable", "disabled"},
	}
	for _, tc := range cases {
		t.Run(tc.method, func(t *testing.T) {
			dir := t.TempDir()
			bin := writeFakeSystemctl(t, dir)
			setState(t, dir, "active", "inactive")
			setState(t, dir, "enabled", "disabled")
			var gotID string
			var gotArgs []string
			fake := func(id string, args []string) ([]byte, int, error) {
				gotID = id
				gotArgs = append([]string(nil), args...)
				switch id {
				case "systemctl-start", "systemctl-restart", "systemctl-reload":
					setState(t, dir, "active", "active")
				case "systemctl-stop":
					setState(t, dir, "active", "inactive")
				case "systemctl-enable":
					setState(t, dir, "enabled", "enabled")
				case "systemctl-disable":
					setState(t, dir, "enabled", "disabled")
				}
				return []byte("ok"), 0, nil
			}
			installTestRuntime(t, ServerRuntime{RootAction: fake, SystemctlBin: bin})
			raw, perr := Call(tc.method, json.RawMessage(`{"instance":"default"}`),
				serverInstances("redis-server"), nil)
			if perr != nil {
				t.Fatalf("Call(%s): %v", tc.method, perr)
			}
			if gotID != tc.wantID {
				t.Fatalf("action id = %q, want %q", gotID, tc.wantID)
			}
			if len(gotArgs) != 1 || gotArgs[0] != "redis-server" {
				t.Fatalf("args = %v, want [redis-server]", gotArgs)
			}
			var result ServerControlResult
			if err := json.Unmarshal(raw, &result); err != nil {
				t.Fatalf("解析结果: %v", err)
			}
			if !result.Executed || !result.Verified || result.ReadBack != tc.readBack {
				t.Fatalf("结果 = %+v, want executed+verified read_back=%s", result, tc.readBack)
			}
		})
	}
}

func TestLifecycleNoChannel(t *testing.T) {
	installTestRuntime(t, ServerRuntime{SystemctlBin: "systemctl"})
	_, perr := Call("redis.server.start", json.RawMessage(`{"instance":"default"}`),
		serverInstances("redis-server"), nil)
	if perr == nil || perr.Code != pluginapi.E_NEED_ROOT {
		t.Fatalf("perr = %v, want E_NEED_ROOT", perr)
	}
}

func TestLifecycleReadBackMismatch(t *testing.T) {
	dir := t.TempDir()
	bin := writeFakeSystemctl(t, dir)
	setState(t, dir, "active", "inactive")
	fake := func(id string, args []string) ([]byte, int, error) {
		return []byte("ok"), 0, nil
	}
	installTestRuntime(t, ServerRuntime{RootAction: fake, SystemctlBin: bin})
	_, perr := Call("redis.server.start", json.RawMessage(`{"instance":"default"}`),
		serverInstances("redis-server"), nil)
	if perr == nil || perr.Code != pluginapi.E_UPSTREAM {
		t.Fatalf("perr = %v, want E_UPSTREAM（回读不符）", perr)
	}
}

func TestLifecycleChannelErrorPreservesCode(t *testing.T) {
	dir := t.TempDir()
	bin := writeFakeSystemctl(t, dir)
	setState(t, dir, "active", "inactive")
	fake := func(id string, args []string) ([]byte, int, error) {
		return nil, -1, &ChannelError{Code: pluginapi.E_NEED_ROOT, Message: "内核未以 root 运行"}
	}
	installTestRuntime(t, ServerRuntime{RootAction: fake, SystemctlBin: bin})
	_, perr := Call("redis.server.start", json.RawMessage(`{"instance":"default"}`),
		serverInstances("redis-server"), nil)
	if perr == nil || perr.Code != pluginapi.E_NEED_ROOT {
		t.Fatalf("perr = %v, want E_NEED_ROOT", perr)
	}
}

func TestLifecycleResolveUnitByCandidates(t *testing.T) {
	dir := t.TempDir()
	bin := writeFakeSystemctl(t, dir)
	setState(t, dir, "units", "redis-server.service enabled")
	installTestRuntime(t, ServerRuntime{SystemctlBin: bin})
	unit, perr := resolveUnit(currentServerRuntime(), InstanceConfig{Name: "default"})
	if perr != nil {
		t.Fatalf("resolveUnit: %v", perr)
	}
	if unit != "redis-server" {
		t.Fatalf("unit = %q, want redis-server", unit)
	}
}

func TestLifecycleValidateUnitRejectsReserved(t *testing.T) {
	for _, unit := range []string{"sshd", "ssh", "kore-agent", "systemd-journald", "network"} {
		if _, perr := validateUnit(unit); perr == nil {
			t.Fatalf("validateUnit(%q) 应拒绝", unit)
		}
	}
	if unit, perr := validateUnit("redis-server.service"); perr != nil || unit != "redis-server" {
		t.Fatalf("validateUnit(redis-server.service) = %q, %v", unit, perr)
	}
}

func TestLifecycleLogs(t *testing.T) {
	dir := t.TempDir()
	journal := filepath.Join(dir, "journalctl")
	if err := os.WriteFile(journal, []byte("#!/bin/sh\necho '2026-12-04 hello redis log'\n"), 0o755); err != nil {
		t.Fatalf("写假 journalctl: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	installTestRuntime(t, ServerRuntime{SystemctlBin: "systemctl"})
	raw, perr := Call("redis.server.logs", json.RawMessage(`{"instance":"default","lines":50}`),
		serverInstances("redis-server"), nil)
	if perr != nil {
		t.Fatalf("Call(server.logs): %v", perr)
	}
	var result ServerLogsResult
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("解析结果: %v", err)
	}
	if result.Unit != "redis-server" || result.Lines != 50 || !strings.Contains(result.Content, "hello redis log") {
		t.Fatalf("result = %+v", result)
	}
}

// rewriteExecutor 只实现 CONFIG REWRITE，用于验证可选执行面。
type rewriteExecutor struct {
	fakeExecutor
	called bool
}

func (r *rewriteExecutor) RewriteConfig(instance InstanceConfig) (ConfigRewriteResult, error) {
	r.called = true
	return ConfigRewriteResult{Instance: instance.Name, Rewritten: true}, nil
}

func TestConfigRewrite(t *testing.T) {
	exec := &rewriteExecutor{}
	raw, perr := Call("redis.config.rewrite", json.RawMessage(`{"instance":"default"}`),
		serverInstances("redis-server"), exec)
	if perr != nil {
		t.Fatalf("Call(config.rewrite): %v", perr)
	}
	if !exec.called {
		t.Fatal("RewriteConfig 未被调用")
	}
	var result ConfigRewriteResult
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("解析结果: %v", err)
	}
	if !result.Rewritten || !result.Verified {
		t.Fatalf("result = %+v, want rewritten+verified", result)
	}
}

func TestConfigRewriteWhitelist(t *testing.T) {
	if err := checkConfigArgs([]string{"CONFIG", "REWRITE"}); err != nil {
		t.Fatalf("CONFIG REWRITE 应放行: %v", err)
	}
	if err := checkConfigArgs([]string{"CONFIG", "REWRITE", "extra"}); err == nil {
		t.Fatal("CONFIG REWRITE 带额外参数应拒绝")
	}
	if err := checkConfigArgs([]string{"CONFIG"}); err == nil {
		t.Fatal("裸 CONFIG 应拒绝")
	}
}
