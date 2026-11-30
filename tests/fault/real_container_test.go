//go:build linux

// 真实容器停机用例：启动真实 redis:7 容器 → 生产 Client 读到真实版本（对照组）→
// docker stop → 再调用方法，必须返回可读连接失败且无结果体。
//
// docker daemon / 镜像 / 启动失败一律 skip 并打印原因与复现命令；stop 之后的断言是硬的
// ——「容器停掉但方法还报成功」会直接失败。
package fault

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pengtang1024/kore-plugin-redis/internal/redisop"
	"github.com/pengtang1024/kore/pkg/pluginapi"
)

const (
	// realContainerImage 是本机需预置的镜像（不联网拉取）。
	realContainerImage = "redis:7"

	// realContainerReadyBudget 是容器首次启动的上限。
	realContainerReadyBudget = 60 * time.Second
)

// TestRealContainerStopReadableFailure 真实容器停机：redis:7 停止后，redis.info 必须
// 返回可读的 E_UPSTREAM（连接拒绝原文），且不得返回结果体。
func TestRealContainerStopReadableFailure(t *testing.T) {
	redisRequireRealFault(t)
	docker := redisRequireBin(t, "docker",
		"复现命令 `docker run -d --rm -p 127.0.0.1::6379 redis:7`，随后 `docker stop <name>`")

	if out, err := exec.Command(docker, "info", "--format", "{{.ServerVersion}}").CombinedOutput(); err != nil {
		redisSkipRealFault(t, fmt.Sprintf("不可用环境：docker daemon 不可用（%v；原文：%s）",
			err, lastLine(string(out))))
	}
	if out, err := exec.Command(docker, "image", "inspect", "--format", "{{.Id}}", realContainerImage).CombinedOutput(); err != nil {
		redisSkipRealFault(t, fmt.Sprintf("不可用环境：本机无 %s 镜像（%v；原文：%s）；复现命令 `docker pull %s`",
			realContainerImage, err, lastLine(string(out)), realContainerImage))
	}

	name := fmt.Sprintf("kore-redis-real-%d-%d", os.Getpid(), time.Now().UnixNano())
	t.Cleanup(func() { _ = exec.Command(docker, "rm", "-f", name).Run() })

	// 端口交给 docker 随机分配，再从 `docker port` 读回，避免「先选端口再启动」的竞态。
	runArgs := []string{"run", "-d", "--rm", "--name", name,
		"-p", "127.0.0.1::6379", realContainerImage}
	if out, err := exec.Command(docker, runArgs...).CombinedOutput(); err != nil {
		redisSkipRealFault(t, fmt.Sprintf("不可用环境：%s 容器启动失败（%v；原文：%s）",
			realContainerImage, err, lastLine(string(out))))
	}

	port, err := containerPublishedPort(docker, name, "6379/tcp")
	if err != nil {
		redisSkipRealFault(t, fmt.Sprintf("不可用环境：读取容器映射端口失败（%v）；复现命令 `docker port %s 6379/tcp`",
			err, name))
	}
	if err := waitRedisContainerReady(docker, name, realContainerReadyBudget); err != nil {
		redisSkipRealFault(t, fmt.Sprintf("不可用环境：%s 未在 %s 内就绪（%v）；复现命令 `docker logs %s`",
			realContainerImage, realContainerReadyBudget, err, name))
	}

	instances := []redisop.InstanceConfig{
		{Name: "default", Host: "127.0.0.1", Port: port, TimeoutS: 10},
	}
	raw, perr := redisop.Call("redis.info", json.RawMessage(`{}`), instances, nil)
	if perr != nil {
		t.Fatalf("容器运行中 redis.info 失败（对照组不成立）：%s（%s）", perr.Code, perr.Message)
	}
	var info redisop.InfoResult
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatalf("解析容器运行中的 INFO 结果失败：%v（raw=%s）", err, raw)
	}
	if !strings.HasPrefix(info.Server.Version, "7.") {
		t.Fatalf("对照读到的 Redis 版本 %q 不是 7.x（不是 redis:7 容器）", info.Server.Version)
	}

	if out, err := exec.Command(docker, "stop", "-t", "5", name).CombinedOutput(); err != nil {
		t.Fatalf("docker stop %s 失败：%v（原文：%s）", name, err, lastLine(string(out)))
	}
	waitRedisEndpointClosed(t, port)

	raw, perr = redisop.Call("redis.info", json.RawMessage(`{}`), instances, nil)
	if perr == nil {
		t.Fatalf("容器已停但 redis.info 返回成功（静默成功）：%s", raw)
	}
	if raw != nil {
		t.Fatalf("停机场景不应带结果体：%s", raw)
	}
	if perr.Code != pluginapi.E_UPSTREAM {
		t.Fatalf("错误码=%q，期望 %q（message=%q）", perr.Code, pluginapi.E_UPSTREAM, perr.Message)
	}
	if !strings.Contains(perr.Message, "连接 Redis") || !strings.Contains(perr.Message, "connection refused") {
		t.Fatalf("停机错误信息不可读（期望连接拒绝原文）：%q", perr.Message)
	}
	if strings.Contains(perr.Message, "超时") {
		t.Fatalf("停机场景落到超时分支（连接拒绝应当立即失败）：%q", perr.Message)
	}

	t.Logf("真实容器停机证据：%s 容器 %s 已停、127.0.0.1:%d 拒绝 TCP；"+
		"停机前 redis.info 读到版本 %s；停机后返回 %s（%q）；结果体为空",
		realContainerImage, name, port, info.Server.Version, perr.Code, perr.Message)
}

// containerPublishedPort 读回容器映射到宿主 127.0.0.1 的端口号。
func containerPublishedPort(docker, name, spec string) (int, error) {
	out, err := exec.Command(docker, "port", name, spec).CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("%v（原文：%s）", err, lastLine(string(out)))
	}
	text := strings.TrimSpace(string(out))
	index := strings.LastIndex(text, ":")
	if index < 0 || index == len(text)-1 {
		return 0, fmt.Errorf("无法从 %q 解析端口", text)
	}
	port, err := strconv.Atoi(text[index+1:])
	if err != nil {
		return 0, fmt.Errorf("端口 %q 非法：%v", text[index+1:], err)
	}
	return port, nil
}

// waitRedisContainerReady 轮询容器内 redis-cli ping，直到返回 PONG 或超时。
func waitRedisContainerReady(docker, name string, budget time.Duration) error {
	deadline := time.Now().Add(budget)
	var last string
	for time.Now().Before(deadline) {
		out, err := exec.Command(docker, "exec", name, "redis-cli", "ping").CombinedOutput()
		text := strings.TrimSpace(string(out))
		if err == nil && text == "PONG" {
			return nil
		}
		last = lastLine(text)
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("等待 PONG 超时；最后一次输出：%s", last)
}

// waitRedisEndpointClosed 断言宿主端口不再接受 TCP（docker stop 后端口映射撤销）。
// 停止后短暂容忍 dockerd 端口回收延迟，但超时仍拒绝连接才算通过。
func waitRedisEndpointClosed(t *testing.T, port int) {
	t.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			return
		}
		_ = conn.Close()
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("容器已停机但 %s 仍接受 TCP", addr)
}
