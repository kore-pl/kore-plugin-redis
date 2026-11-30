package redisop

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/pengtang1024/kore/pkg/pluginapi"
)

// recordingBgsaveExecutor 复用本仓已有的 fakeExecutor 替身，只覆盖 Bgsave 以记录
// 「写操作确实到达执行面」。其余 Executor 方法由嵌入的 fakeExecutor 提供，
// 全程不建连、不碰真实 Redis / 文件系统 / 网络 / root。
type recordingBgsaveExecutor struct {
	fakeExecutor
	bgsaveCalls int
	gotInstance InstanceConfig
}

var _ Executor = (*recordingBgsaveExecutor)(nil)

func (r *recordingBgsaveExecutor) Bgsave(instance InstanceConfig) (BgsaveResult, error) {
	r.bgsaveCalls++
	r.gotInstance = instance
	return BgsaveResult{Started: true, Message: "Background saving started"}, nil
}

// TestBgsaveZeroParam 证明 redis.bgsave 这一写操作在「零参数」输入下不会返回 E_INVALID。
//
// 为什么选 bgsave：它是本插件方法面里唯一真正不需要业务参数的写操作——触发后台 RDB
// 落盘（info.json 声明为 system:admin）。它的入参形状 infoParams 只有一个可选
// instance：单实例配置下省略 instance 是契约允许的默认路径，因此 params 空对象就是
// 用户「不填任何参数点一下」的真实输入，而不是人为拼出来的退化用例。
//
// 为什么走 Call()+fakeExecutor：dispatch() 内部把 exec 写死为 nil（真实 RESP 客户端），
// 无法在进程内替身注入；internal/redisop.Call() 接受 Executor 接口，是本仓真实存在的
// 入进程执行路径。用 fakeExecutor 级替身即可跑通，不触碰任何真实系统状态。
//
// 断言三层：①执行面被调用（证明到达执行路径而非在参数校验处被挡回）；②结果不是
// E_INVALID（A1 本体）；③结果如实反映成功态（started=true）。
func TestBgsaveZeroParam(t *testing.T) {
	instances := []InstanceConfig{{Name: "default", Host: "127.0.0.1", Port: 6379}}
	exec := &recordingBgsaveExecutor{}

	// 空对象是 bgsave 的真实零参数输入：没有 instance / key / value 等任何业务参数。
	result, perr := Call("redis.bgsave", json.RawMessage("{}"), instances, exec)

	// ① 执行面必须真的被调用，且收到的是唯一配置的实例（省略 instance 的默认解析）。
	if exec.bgsaveCalls != 1 {
		t.Fatalf("bgsave 执行面调用次数=%d，期望 1（若参数校验提前挡回则未到达执行面）", exec.bgsaveCalls)
	}
	if exec.gotInstance.Name != "default" {
		t.Fatalf("执行面收到实例=%q，期望 %q", exec.gotInstance.Name, "default")
	}

	// ② A1 本体：零参数写操作不得返回 E_INVALID。
	// 允许的真值结局：成功 / E_NEED_ROOT / E_UNAVAILABLE / E_CONFIRM_REQUIRED；
	// 本用例用替身稳定返回成功，因此这里进一步断言成功态。
	if perr != nil && perr.Code == pluginapi.E_INVALID {
		t.Fatalf("零参数写操作 redis.bgsave 返回 E_INVALID: %s", perr.Message)
	}
	if perr != nil {
		t.Fatalf("替身路径下不应出现非成功结局，实际错误码=%s 消息=%s", perr.Code, perr.Message)
	}

	// ③ 结果如实反映成功态（执行面返回的 started=true 被结构化透传）。
	if !strings.Contains(string(result), `"started":true`) {
		t.Fatalf("结果未含成功态 started=true: %s", result)
	}
}
