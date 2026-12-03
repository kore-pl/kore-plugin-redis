// Package redislife 封装 Redis 生命周期需要的 systemd 只读探测与日志读取。
//
// 为什么要单独成包：redisop 是 Redis 连接/命令执行面，安全约束禁止它 import os/exec
// （密码不能进入任何子进程 argv）。把 systemctl/journalctl 的调用隔离到本包，
// 既保留 redisop 的无子进程约束，又提供启停回读所需的宿主能力。
package redislife

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// ListUnits 列出已安装的 service 单元（去掉 .service 后缀）。
func ListUnits(systemctlBin string) (map[string]struct{}, error) {
	bin := systemctlBin
	if bin == "" {
		bin = "systemctl"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "list-unit-files", "--type=service",
		"--no-legend", "--no-pager")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%v %s", err, strings.TrimSpace(stderr.String()))
	}
	units := make(map[string]struct{})
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		name := strings.TrimSuffix(fields[0], ".service")
		units[name] = struct{}{}
	}
	return units, nil
}

// ReadState 回读 systemd 状态（is-active / is-enabled）。
//
// is-active / is-enabled 用退出码表达状态；有 stdout 时按状态返回，
// 不能把「inactive 的退出码 3」判成命令失败。
func ReadState(systemctlBin, unit, verb string) (string, error) {
	bin := systemctlBin
	if bin == "" {
		bin = "systemctl"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, verb, unit)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	text := strings.TrimSpace(string(out))
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && text != "" {
			return text, nil
		}
		if ctx.Err() == context.DeadlineExceeded {
			return text, fmt.Errorf("systemctl %s %s 超时", verb, unit)
		}
		return text, fmt.Errorf("systemctl %s %s: %v %s", verb, unit, err, strings.TrimSpace(stderr.String()))
	}
	return text, nil
}

// Journal 读取单元日志（journalctl，最多 limit 字节的头部）。
func Journal(unit string, lines int) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "journalctl", "-u", unit, "-n", strconv.Itoa(lines),
		"--no-pager", "-o", "short-iso")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return "", fmt.Errorf("读取 %s 日志超时", unit)
		}
		return "", fmt.Errorf("读取 %s 日志失败: %v %s（非 root 且不在 systemd-journal 组时可能被拒绝）",
			unit, err, strings.TrimSpace(stderr.String()))
	}
	return string(out), nil
}
