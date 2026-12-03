package redisop

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/pengtang1024/kore-plugin-redis/internal/redislife"
	"github.com/pengtang1024/kore/pkg/pluginapi"
)

// 本文件是**Redis 软件/实例生命周期**面：启停、自启、日志、CONFIG REWRITE。
//
// 定位（2026-12 对标校正）：redis 插件的核心管理对象是 Redis 软件与实例，
// 不是键值数据。键值浏览/编辑保留为次级数据工作台，不参与生命周期评分。
//
// 执行边界：插件进程低权，启停经内核 root-action 通道；unit 由实例 service 字段
// 或 KORE_REDIS_SERVICE 指定，未指定时按候选探测。CONFIG REWRITE 走已有 RESP
// 客户端（命令白名单内），把运行时配置持久化到 redis.conf。

// RootActionFunc 是内核 root-action 通道的调用面（main 在环境变量齐备时注入）。
type RootActionFunc func(actionID string, args []string) (stdout []byte, exitCode int, err error)

// ServerRuntime 是生命周期面需要的运行期配置。
type ServerRuntime struct {
	RootAction     RootActionFunc
	SystemctlBin   string
	UnitCandidates []string
}

var (
	serverRuntimeMu sync.RWMutex
	serverRuntime   ServerRuntime
)

// SetServerRuntime 由 main 在启动时注入生命周期配置（单进程单配置）。
func SetServerRuntime(runtime ServerRuntime) {
	serverRuntimeMu.Lock()
	defer serverRuntimeMu.Unlock()
	serverRuntime = runtime
}

// currentServerRuntime 读取生命周期配置。
func currentServerRuntime() ServerRuntime {
	serverRuntimeMu.RLock()
	defer serverRuntimeMu.RUnlock()
	return serverRuntime
}

// 生命周期动作（对外参数 action 的取值）。
const (
	ServerActionStart   = "start"
	ServerActionStop    = "stop"
	ServerActionRestart = "restart"
	ServerActionReload  = "reload"
	ServerActionEnable  = "enable"
	ServerActionDisable = "disable"
)

// serverActionIDs 把对外动作映射到 info.json 的动作 id。
var serverActionIDs = map[string]string{
	ServerActionStart:   "systemctl-start",
	ServerActionStop:    "systemctl-stop",
	ServerActionRestart: "systemctl-restart",
	ServerActionReload:  "systemctl-reload",
	ServerActionEnable:  "systemctl-enable",
	ServerActionDisable: "systemctl-disable",
}

// lifecycleMethods 是点分生命周期方法（与 methodTable / dottedMethods 分离）。
var lifecycleMethods = map[string]struct{}{
	"server.start": {}, "server.stop": {}, "server.restart": {}, "server.reload": {},
	"server.enable": {}, "server.disable": {}, "server.logs": {}, "config.rewrite": {},
}

// defaultUnitCandidates 是未配置 service 时的 systemd 单元候选。
var defaultUnitCandidates = []string{"redis-server", "redis", "valkey"}

// unitNamePattern 是 systemd 单元名允许的字符集（不含 .service 后缀）。
var unitNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:_.@-]{0,127}$`)

// reservedUnitPrefixes 是本地拒绝前缀；内核另有受保护单元清单，二者都不放行。
var reservedUnitPrefixes = []string{"kore", "ssh", "systemd-", "dbus"}

// reservedUnits 是本地明确拒绝的单元名。
var reservedUnits = map[string]struct{}{
	"network":    {},
	"networking": {},
	"remote-fs":  {},
}

// ChannelError 是内核 root-action 通道返回的结构化错误（保留协议错误码）。
type ChannelError struct {
	Code    string
	Message string
}

// Error 实现 error。
func (e *ChannelError) Error() string { return e.Code + ": " + e.Message }

// serverControlParams 是 server.* 启停方法的入参。
type serverControlParams struct {
	Instance string `json:"instance"`
	Action   string `json:"action"`
}

// ServerControlResult 是 server.* 启停方法的结果。
type ServerControlResult struct {
	Instance string `json:"instance"`
	Action   string `json:"action"`
	Unit     string `json:"unit"`
	Executed bool   `json:"executed"`
	ExitCode int    `json:"exit_code"`
	Stdout   string `json:"stdout,omitempty"`
	ReadBack string `json:"read_back"`
	Verified bool   `json:"verified"`
	Error    string `json:"error,omitempty"`
}

// serverLogsParams 是 server.logs 的入参。
type serverLogsParams struct {
	Instance string `json:"instance"`
	Lines    int    `json:"lines"`
}

// ServerLogsResult 是 server.logs 的结果。
type ServerLogsResult struct {
	Instance string `json:"instance"`
	Unit     string `json:"unit"`
	Lines    int    `json:"lines"`
	Content  string `json:"content"`
}

// ConfigRewriteResult 是 redis.config.rewrite 的结果。
type ConfigRewriteResult struct {
	Instance  string `json:"instance"`
	Rewritten bool   `json:"rewritten"`
	Verified  bool   `json:"verified"`
}

// logs 条数上限（避免一次拉爆 journal）。
const (
	defaultLogLines = 200
	maxLogLines     = 1000
)

// callLifecycle 分派生命周期方法。
func callLifecycle(verb string, raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	switch verb {
	case "server.logs":
		return callServerLogs(raw, instances)
	case "config.rewrite":
		return callConfigRewrite(raw, instances, exec)
	default:
		return callServerControl(verb, raw, instances)
	}
}

// callServerControl 执行实例启停/自启动作，并回读 systemd 状态。
func callServerControl(verb string, raw json.RawMessage, instances []InstanceConfig) (json.RawMessage, *pluginapi.Error) {
	action := strings.TrimPrefix(verb, "server.")
	actionID, ok := serverActionIDs[action]
	if !ok {
		return nil, invalid(fmt.Sprintf("未知生命周期动作 %q", verb))
	}
	var p serverControlParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	if strings.TrimSpace(p.Action) != "" && strings.TrimSpace(p.Action) != action {
		return nil, invalid(fmt.Sprintf("action 参数 %q 与方法 %q 不一致", p.Action, verb))
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	runtime := currentServerRuntime()
	unit, perr := resolveUnit(runtime, instance)
	if perr != nil {
		return nil, perr
	}
	if runtime.RootAction == nil {
		return nil, &pluginapi.Error{
			Code: pluginapi.E_NEED_ROOT,
			Message: fmt.Sprintf("插件未获得内核 root-action 通道，无法执行 systemctl %s %s；"+
				"请由内核注入 KORE_KERNEL_SOCK / KORE_PLUGIN_TOKEN / KORE_PLUGIN_ID 后重试，"+
				"或以 root 手工执行 `systemctl %s %s`", action, unit, action, unit),
		}
	}
	result := ServerControlResult{Instance: instance.Name, Action: action, Unit: unit}
	stdout, exitCode, err := runtime.RootAction(actionID, []string{unit})
	result.ExitCode = exitCode
	result.Stdout = truncateText(string(stdout), 2048)
	if err != nil {
		result.Error = err.Error()
		var channelErr *ChannelError
		if errors.As(err, &channelErr) && strings.HasPrefix(channelErr.Code, "E_") {
			return nil, &pluginapi.Error{Code: channelErr.Code, Message: channelErr.Message}
		}
		return nil, upstream("执行 systemctl " + action + " " + unit + " 失败: " + err.Error())
	}
	if exitCode != 0 {
		result.Error = fmt.Sprintf("systemctl 退出码 %d", exitCode)
		return nil, upstream("执行 systemctl " + action + " " + unit + " 失败: 退出码 " +
			strconv.Itoa(exitCode) + "；请检查该单元是否支持 " + action)
	}
	result.Executed = true

	readBack, rbErr := readBackState(runtime, unit, action)
	result.ReadBack = readBack
	if rbErr != nil {
		result.Error = rbErr.Error()
		return nil, upstream("已执行 systemctl " + action + " " + unit + "，但回读失败: " + rbErr.Error())
	}
	if !stateMatches(action, readBack) {
		result.Error = "回读状态与期望不符"
		return nil, upstream("已执行 systemctl " + action + " " + unit + "，但回读为 " + readBack +
			"（期望 " + expectedState(action) + "）；不把「命令退出 0」当作已生效")
	}
	result.Verified = true
	return encode(result)
}

// callServerLogs 读取单元日志（journalctl，只读）。
func callServerLogs(raw json.RawMessage, instances []InstanceConfig) (json.RawMessage, *pluginapi.Error) {
	var p serverLogsParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	runtime := currentServerRuntime()
	unit, perr := resolveUnit(runtime, instance)
	if perr != nil {
		return nil, perr
	}
	lines := p.Lines
	if lines <= 0 {
		lines = defaultLogLines
	}
	if lines > maxLogLines {
		lines = maxLogLines
	}
	out, err := redislife.Journal(unit, lines)
	if err != nil {
		return nil, upstream(err.Error())
	}
	return encode(ServerLogsResult{
		Instance: instance.Name, Unit: unit, Lines: lines,
		Content: truncateText(out, 64*1024),
	})
}

// callConfigRewrite 把运行时配置持久化到 redis.conf（CONFIG REWRITE）。
func callConfigRewrite(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p infoParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	rewriter, ok := exec.(interface {
		RewriteConfig(InstanceConfig) (ConfigRewriteResult, error)
	})
	if !ok {
		return nil, &pluginapi.Error{
			Code:    pluginapi.E_UNSUPPORTED,
			Message: "当前执行面不支持 CONFIG REWRITE（仅内置 RESP 客户端实现）",
		}
	}
	result, err := rewriter.RewriteConfig(instance)
	if err != nil {
		return nil, classify(err)
	}
	result.Verified = result.Rewritten
	return encode(result)
}

// resolveUnit 解析实例对应的 systemd 单元：显式配置优先，否则按候选探测。
func resolveUnit(runtime ServerRuntime, instance InstanceConfig) (string, *pluginapi.Error) {
	if strings.TrimSpace(instance.SystemdUnit) != "" {
		return validateUnit(instance.SystemdUnit)
	}
	candidates := runtime.UnitCandidates
	if len(candidates) == 0 {
		candidates = defaultUnitCandidates
	}
	installed, listErr := redislife.ListUnits(runtime.SystemctlBin)
	for _, candidate := range candidates {
		if _, ok := installed[candidate]; ok {
			return validateUnit(candidate)
		}
	}
	if listErr != nil {
		return "", &pluginapi.Error{
			Code: pluginapi.E_UPSTREAM,
			Message: "无法列出 systemd 单元，且实例未显式配置 service: " + listErr.Error() +
				"；请设置 KORE_REDIS_SERVICE=<单元名>",
		}
	}
	return "", &pluginapi.Error{
		Code: pluginapi.E_NOTFOUND,
		Message: fmt.Sprintf("未找到已安装的 Redis 单元（候选：%s）；请设置 KORE_REDIS_SERVICE=<单元名> 指认实际单元",
			strings.Join(candidates, ", ")),
	}
}

// validateUnit 校验并归一 systemd 单元名（去掉 .service 后缀）。
func validateUnit(unit string) (string, *pluginapi.Error) {
	normalized := strings.TrimSpace(unit)
	normalized = strings.TrimSuffix(normalized, ".service")
	if !unitNamePattern.MatchString(normalized) {
		return "", invalid(fmt.Sprintf("systemd 单元名 %q 非法", unit))
	}
	lower := strings.ToLower(normalized)
	for _, prefix := range reservedUnitPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return "", invalid(fmt.Sprintf("拒绝操作受保护单元 %q（前缀 %s）", normalized, prefix))
		}
	}
	if _, ok := reservedUnits[lower]; ok {
		return "", invalid(fmt.Sprintf("拒绝操作受保护单元 %q", normalized))
	}
	return normalized, nil
}

// readBackState 回读 systemd 状态：自启用 is-enabled，其余用 is-active。
func readBackState(runtime ServerRuntime, unit, action string) (string, error) {
	verb := "is-active"
	if action == ServerActionEnable || action == ServerActionDisable {
		verb = "is-enabled"
	}
	return redislife.ReadState(runtime.SystemctlBin, unit, verb)
}

// expectedState 返回动作的期望回读状态。
func expectedState(action string) string {
	switch action {
	case ServerActionEnable:
		return "enabled"
	case ServerActionDisable:
		return "disabled"
	case ServerActionStop:
		return "inactive"
	default:
		return "active"
	}
}

// stateMatches 判断回读状态是否满足动作期望。
func stateMatches(action, state string) bool {
	if action == ServerActionStop {
		return state == "inactive" || state == "failed"
	}
	return state == expectedState(action)
}

// truncateText 截断过长输出，避免响应膨胀（保留头部，够定位即可）。
func truncateText(text string, limit int) string {
	trimmed := strings.TrimSpace(text)
	if len(trimmed) <= limit {
		return trimmed
	}
	return trimmed[:limit] + "…（已截断）"
}
