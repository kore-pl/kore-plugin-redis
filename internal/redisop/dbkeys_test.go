package redisop

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/pengtang1024/kore/pkg/pluginapi"
)

// 逻辑库（DB0–DB15）与分类型键管理的方法面单测。
//
// 覆盖三类不可放宽的约束：
//  1. 逻辑库索引必须落在 0–15，越界本地拒绝（不依赖服务端 databases 配置）；
//  2. 批量删除沿用 100 键上限 + 去重 + 单键长度校验；
//  3. dbFlush 的两级确认（confirm 开关 + 逐字短语）与 audit_note 审计必须同时在位，
//     缺任何一项都在触达执行面前拒绝。

// dbMethods 是本次新增的 9 个方法与其合法参数，供表驱动断言复用。
var dbMethods = []struct {
	name   string
	method string
	params string
}{
	{"dbList", "redis.dbList", `{}`},
	{"dbSelect", "redis.dbSelect", `{"db":1}`},
	{"keyScan", "redis.keyScan", `{"db":0,"pattern":"kore:*","page":1,"page_size":50,"count":100}`},
	{"keyValue", "redis.keyValue", `{"db":0,"key":"kore:demo","type":"string"}`},
	{"keySet", "redis.keySet", `{"db":0,"key":"kore:demo","type":"string","value":"v","replace":true}`},
	{"keyDelete", "redis.keyDelete", `{"db":0,"keys":["kore:a","kore:b"]}`},
	{"keyTtl", "redis.keyTtl", `{"db":0,"key":"kore:demo","seconds":60}`},
	{"keyRename", "redis.keyRename", `{"db":0,"key":"kore:demo","new_key":"kore:renamed"}`},
	{"dbFlush", "redis.dbFlush", `{"db":0,"confirm":true,"confirm_text":"FLUSHDB 0","audit_note":"清理测试数据"}`},
}

// TestDBMethodsRegistered 9 个新方法都在方法面里，且 Methods() 与 dispatch 口径一致。
func TestDBMethodsRegistered(t *testing.T) {
	methods := make(map[string]struct{})
	for _, name := range Methods() {
		methods[name] = struct{}{}
	}
	for _, m := range dbMethods {
		if _, ok := methods[m.method]; !ok {
			t.Errorf("方法面缺少 %s", m.method)
		}
		if verb, ok := businessVerb(m.method); !ok || methodPrefix+verb != m.method {
			t.Errorf("businessVerb(%s)=(%q,%v)", m.method, verb, ok)
		}
	}
	if len(Methods()) != 36 {
		t.Errorf("业务方法数=%d，期望 36（19 既有 + 9 新增 + 8 生命周期）", len(Methods()))
	}
}

// TestDBMethodsSuccess 合法参数走通执行面并回显库号/实例名。
func TestDBMethodsSuccess(t *testing.T) {
	text := "bar"
	exec := fakeExecutor{
		dbList:    DBListResult{Instance: "default", Databases: []DBEntry{{Index: 0, Keys: 2}}, TotalKeys: 2, Configured: 16},
		dbSelect:  DBSelectResult{DB: 1, Available: true, Keys: 3, Samples: []string{"a"}},
		keyScan:   KeyScanResult{DB: 0, Keys: []KeyEntry{{Key: "kore:a", Type: "string", TTLS: -1}}, Page: 1, PageSize: 50, Total: 1},
		keyValue:  KeyValueResult{Key: "kore:demo", Type: "string", TTLS: -1, Length: 3, StringValue: &text},
		keySet:    KeySetResult{Key: "kore:demo", Type: "string", Written: 1, TTLs: -1, Replace: true},
		keyDelete: KeyDeleteResult{DB: 0, Deleted: 2, Keys: []string{"kore:a", "kore:b"}},
		keyTTL:    KeyTTLResult{Key: "kore:demo", TTLs: 60},
		keyRename: KeyRenameResult{Key: "kore:demo", NewKey: "kore:renamed", Renamed: true, NX: true},
		dbFlush:   DBFlushResult{DB: 0, Flushed: true, Async: true, Message: "已异步清空 db0"},
	}
	cases := []struct {
		method string
		params string
		want   string
		// noDBField：dbList 的结果用 default_db / databases 表达库视图，不单列 db。
		noDBField bool
	}{
		{"redis.dbList", `{}`, `"configured_databases":16`, true},
		{"redis.dbSelect", `{"db":1}`, `"available":true`, false},
		{"redis.keyScan", `{"db":0,"page":1,"page_size":50}`, `"total":1`, false},
		{"redis.keyValue", `{"db":0,"key":"kore:demo"}`, `"string_value":"bar"`, false},
		{"redis.keySet", `{"db":0,"key":"kore:demo","type":"string","value":"v","replace":true}`, `"replace":true`, false},
		{"redis.keyDelete", `{"db":0,"keys":["kore:a","kore:b"]}`, `"deleted":2`, false},
		{"redis.keyTtl", `{"db":0,"key":"kore:demo","seconds":60}`, `"ttl_s":60`, false},
		{"redis.keyRename", `{"db":0,"key":"kore:demo","new_key":"kore:renamed"}`, `"renamed":true`, false},
		{"redis.dbFlush", `{"db":0,"confirm":true,"confirm_text":"FLUSHDB 0","audit_note":"清理测试数据"}`, `"async":true`, false},
	}
	for _, c := range cases {
		result, perr := Call(c.method, json.RawMessage(c.params), testInstances(), exec)
		if perr != nil {
			t.Fatalf("%s 意外错误: %v", c.method, perr)
		}
		if !strings.Contains(string(result), c.want) {
			t.Fatalf("%s 结果=%s，未含 %q", c.method, result, c.want)
		}
		if !c.noDBField && !strings.Contains(string(result), `"db":`) {
			t.Fatalf("%s 结果未回显 db: %s", c.method, result)
		}
	}
}

// TestLogicalDBRange 逻辑库索引必须落在 0–15：负数与 16 都本地拒绝，不改执行面。
func TestLogicalDBRange(t *testing.T) {
	// 每个方法用自己的最小合法参数，只把 db 换成越界值——否则先命中的是「未知字段」而不是库范围。
	builders := map[string]func(string) string{
		"redis.dbSelect":  func(db string) string { return `{"db":` + db + `}` },
		"redis.keyScan":   func(db string) string { return `{"db":` + db + `,"pattern":"*"}` },
		"redis.keyValue":  func(db string) string { return `{"db":` + db + `,"key":"k","type":"string"}` },
		"redis.keySet":    func(db string) string { return `{"db":` + db + `,"key":"k","type":"string","value":"v"}` },
		"redis.keyDelete": func(db string) string { return `{"db":` + db + `,"keys":["k"]}` },
		"redis.keyTtl":    func(db string) string { return `{"db":` + db + `,"key":"k","seconds":60}` },
		"redis.keyRename": func(db string) string { return `{"db":` + db + `,"key":"k","new_key":"n"}` },
	}
	for method, build := range builders {
		for _, db := range []string{"-1", "16", "99"} {
			_, perr := Call(method, json.RawMessage(build(db)), testInstances(), fakeExecutor{})
			if perr == nil || perr.Code != pluginapi.E_INVALID {
				t.Fatalf("%s db=%s 错误=%v，期望 E_INVALID", method, db, perr)
			}
			if !strings.Contains(perr.Message, "0-15") {
				t.Fatalf("%s db=%s 错误信息 %q 未说明 0-15 范围", method, db, perr.Message)
			}
		}
	}
	// 边界值 0 与 15 必须有执行面调用（用替身返回成功）。
	for _, db := range []int{0, 15} {
		params := `{"db":` + itoa(db) + `}`
		if _, perr := Call("redis.dbSelect", json.RawMessage(params), testInstances(), fakeExecutor{}); perr != nil {
			t.Fatalf("dbSelect db=%d 应成功: %v", db, perr)
		}
	}
}

// TestKeyDeleteBatchLimit 批量删除沿用 100 键上限，超限拒绝并提示分批。
func TestKeyDeleteBatchLimit(t *testing.T) {
	over := `{"db":0,"keys":` + manyKeys(101) + `}`
	_, perr := Call("redis.keyDelete", json.RawMessage(over), testInstances(), fakeExecutor{})
	if perr == nil || perr.Code != pluginapi.E_INVALID {
		t.Fatalf("101 键错误=%v，期望 E_INVALID", perr)
	}
	if !strings.Contains(perr.Message, "100") {
		t.Fatalf("超限错误信息 %q 未给出上限数字", perr.Message)
	}
	// 恰好 100 个键放行；重复键与超长键拒绝。
	if _, perr := Call("redis.keyDelete", json.RawMessage(`{"db":0,"keys":`+manyKeys(100)+`}`), testInstances(), fakeExecutor{}); perr != nil {
		t.Fatalf("100 键应放行: %v", perr)
	}
	duplicate := `{"db":0,"keys":["kore:a","kore:a"]}`
	if _, perr := Call("redis.keyDelete", json.RawMessage(duplicate), testInstances(), fakeExecutor{}); perr == nil || perr.Code != pluginapi.E_INVALID {
		t.Fatalf("重复键错误=%v，期望 E_INVALID", perr)
	}
	long := `{"db":0,"keys":["` + strings.Repeat("k", maxKeyLen+1) + `"]}`
	if _, perr := Call("redis.keyDelete", json.RawMessage(long), testInstances(), fakeExecutor{}); perr == nil || perr.Code != pluginapi.E_INVALID {
		t.Fatalf("超长键错误=%v，期望 E_INVALID", perr)
	}
	empty := `{"db":0,"keys":[]}`
	if _, perr := Call("redis.keyDelete", json.RawMessage(empty), testInstances(), fakeExecutor{}); perr == nil || perr.Code != pluginapi.E_INVALID {
		t.Fatalf("空 keys 错误=%v，期望 E_INVALID", perr)
	}
}

// TestDBFlushTwoLevelConfirm dbFlush 的两级确认 + audit_note 缺一不可，且全部在触达执行面前拒绝。
func TestDBFlushTwoLevelConfirm(t *testing.T) {
	recorder := &recordingFlushExecutor{}
	cases := []struct {
		name   string
		params string
		want   string
	}{
		{"缺 confirm", `{"db":0,"confirm_text":"FLUSHDB 0","audit_note":"清理"}`, "confirm=true"},
		{"缺短语", `{"db":0,"confirm":true,"audit_note":"清理"}`, "confirm_text"},
		{"短语错库号", `{"db":1,"confirm":true,"confirm_text":"FLUSHDB 0","audit_note":"清理"}`, "FLUSHDB 1"},
		{"短语大小写不符", `{"db":0,"confirm":true,"confirm_text":"flushdb 0","audit_note":"清理"}`, "FLUSHDB 0"},
		{"缺审计说明", `{"db":0,"confirm":true,"confirm_text":"FLUSHDB 0"}`, "audit_note"},
		{"审计说明过短", `{"db":0,"confirm":true,"confirm_text":"FLUSHDB 0","audit_note":"x"}`, "至少 2 个字符"},
	}
	for _, c := range cases {
		_, perr := Call("redis.dbFlush", json.RawMessage(c.params), testInstances(), recorder)
		if perr == nil || perr.Code != pluginapi.E_INVALID {
			t.Fatalf("%s 错误=%v，期望 E_INVALID", c.name, perr)
		}
		if !strings.Contains(perr.Message, c.want) {
			t.Fatalf("%s 错误信息 %q 未含 %q", c.name, perr.Message, c.want)
		}
	}
	if recorder.calls != 0 {
		t.Fatalf("被拒绝的清库请求触达了执行面 %d 次（必须在门控处拒绝）", recorder.calls)
	}

	// 合法请求：执行面被调用一次，且 audit_note 原样回显（证明审计字段进入结果）。
	result, perr := Call("redis.dbFlush",
		json.RawMessage(`{"db":3,"confirm":true,"confirm_text":"FLUSHDB 3","audit_note":"发布前清理预发数据"}`),
		testInstances(), recorder)
	if perr != nil {
		t.Fatalf("合法清库意外失败: %v", perr)
	}
	if recorder.calls != 1 {
		t.Fatalf("执行面调用次数=%d，期望 1", recorder.calls)
	}
	if recorder.gotDB != 3 {
		t.Fatalf("执行面收到库号=%d，期望 3（必须 SELECT 目标库而不是默认库）", recorder.gotDB)
	}
	if !strings.Contains(string(result), `"audit_note":"发布前清理预发数据"`) {
		t.Fatalf("结果未回显 audit_note: %s", result)
	}
}

// recordingFlushExecutor 记录 DBFlush 是否被调用与调用时的库号（其余方法走 fakeExecutor）。
type recordingFlushExecutor struct {
	fakeExecutor
	calls int
	gotDB int
}

func (r *recordingFlushExecutor) DBFlush(instance InstanceConfig) (DBFlushResult, error) {
	r.calls++
	r.gotDB = instance.DB
	return DBFlushResult{DB: instance.DB, Flushed: true, Async: true, Message: "已异步清空"}, nil
}

// TestKeyScanPagingLimits 分页参数上限与类型过滤枚举。
func TestKeyScanPagingLimits(t *testing.T) {
	cases := []struct {
		params string
		want   string
	}{
		{`{"db":0,"page_size":201}`, "page_size 超过上限 200"},
		{`{"db":0,"page":10001}`, "page 超过上限"},
		{`{"db":0,"count":1001}`, "count 超过上限"},
		{`{"db":0,"type":"bogus"}`, "type=bogus 非法"},
		{`{"db":0,"pattern":"` + strings.Repeat("a", maxPatternLen+1) + `"}`, "pattern 超过"},
	}
	for _, c := range cases {
		_, perr := Call("redis.keyScan", json.RawMessage(c.params), testInstances(), fakeExecutor{})
		if perr == nil || perr.Code != pluginapi.E_INVALID {
			t.Fatalf("%s 错误=%v，期望 E_INVALID", c.params, perr)
		}
		if !strings.Contains(perr.Message, c.want) {
			t.Fatalf("%s 错误信息 %q 未含 %q", c.params, perr.Message, c.want)
		}
	}
	// type=all 与省略等价，必须放行。
	for _, params := range []string{`{"db":0}`, `{"db":0,"type":"all"}`, `{"db":0,"type":"zset"}`} {
		if _, perr := Call("redis.keyScan", json.RawMessage(params), testInstances(), fakeExecutor{}); perr != nil {
			t.Fatalf("%s 应放行: %v", params, perr)
		}
	}
}

// TestKeyTTLBoundary seconds 只接受正整数或 -1（清除 TTL）。
func TestKeyTTLBoundary(t *testing.T) {
	cases := []struct {
		params string
		want   string
	}{
		{`{"db":0,"key":"k"}`, "缺少必填参数 seconds"},
		{`{"db":0,"key":"k","seconds":0}`, "seconds=0 无意义"},
		{`{"db":0,"key":"k","seconds":-2}`, "只接受正整数或 -1"},
		{`{"db":0,"key":"k","seconds":` + itoa(maxTTLSeconds+1) + `}`, "超过上限"},
		{`{"db":0,"key":"","seconds":60}`, "key 不能为空"},
	}
	for _, c := range cases {
		_, perr := Call("redis.keyTtl", json.RawMessage(c.params), testInstances(), fakeExecutor{})
		if perr == nil || perr.Code != pluginapi.E_INVALID {
			t.Fatalf("%s 错误=%v，期望 E_INVALID", c.params, perr)
		}
		if !strings.Contains(perr.Message, c.want) {
			t.Fatalf("%s 错误信息 %q 未含 %q", c.params, perr.Message, c.want)
		}
	}
	if _, perr := Call("redis.keyTtl", json.RawMessage(`{"db":0,"key":"k","seconds":-1}`), testInstances(), fakeExecutor{}); perr != nil {
		t.Fatalf("seconds=-1（清除 TTL）应放行: %v", perr)
	}
}

// TestKeyRenameNXDefault 默认 RENAMENX 不覆盖；覆盖必须 nx:false + confirm:true。
func TestKeyRenameNXDefault(t *testing.T) {
	recorder := &recordingRenameExecutor{}
	if _, perr := Call("redis.keyRename", json.RawMessage(`{"db":0,"key":"a","new_key":"b"}`), testInstances(), recorder); perr != nil {
		t.Fatalf("默认重命名意外失败: %v", perr)
	}
	if !recorder.gotNX {
		t.Fatal("默认应为 nx=true（RENAMENX 不覆盖）")
	}
	_, perr := Call("redis.keyRename", json.RawMessage(`{"db":0,"key":"a","new_key":"b","nx":false}`), testInstances(), recorder)
	if perr == nil || perr.Code != pluginapi.E_INVALID {
		t.Fatalf("nx:false 无 confirm 错误=%v，期望 E_INVALID", perr)
	}
	if _, perr := Call("redis.keyRename", json.RawMessage(`{"db":0,"key":"a","new_key":"b","nx":false,"confirm":true}`), testInstances(), recorder); perr != nil {
		t.Fatalf("nx:false + confirm 应放行: %v", perr)
	}
	if recorder.gotNX {
		t.Fatal("nx:false + confirm 时执行面应收到 nx=false")
	}
	same := `{"db":0,"key":"a","new_key":"a"}`
	if _, perr := Call("redis.keyRename", json.RawMessage(same), testInstances(), recorder); perr == nil || perr.Code != pluginapi.E_INVALID {
		t.Fatalf("同名重命名错误=%v，期望 E_INVALID", perr)
	}
}

// recordingRenameExecutor 记录 KeyRename 的 nx 取值。
type recordingRenameExecutor struct {
	fakeExecutor
	gotNX bool
}

func (r *recordingRenameExecutor) KeyRename(_ InstanceConfig, key, newKey string, nx bool) (KeyRenameResult, error) {
	r.gotNX = nx
	return KeyRenameResult{Key: key, NewKey: newKey, Renamed: true, NX: nx}, nil
}

// TestKeyValueTypeMismatch keyValue 的 type 与键实际类型不一致时返回明确错误。
// 用替身模拟执行面的类型不一致错误路径（真实 RESP 路径由 e2e 覆盖）。
func TestKeyValueTypeMismatch(t *testing.T) {
	exec := fakeExecutor{err: opErrorf(pluginapi.E_INVALID, "键的实际类型是 hash，与请求的 type=string 不一致")}
	_, perr := Call("redis.keyValue", json.RawMessage(`{"db":0,"key":"k","type":"string"}`), testInstances(), exec)
	if perr == nil || perr.Code != pluginapi.E_INVALID {
		t.Fatalf("类型不一致错误=%v，期望 E_INVALID", perr)
	}
	invalid := `{"db":0,"key":"k","type":"stream"}`
	if _, perr := Call("redis.keyValue", json.RawMessage(invalid), testInstances(), fakeExecutor{}); perr == nil || perr.Code != pluginapi.E_INVALID {
		t.Fatalf("stream 取值错误=%v，期望 E_INVALID（取值只支持 5 类）", perr)
	}
}

// TestDBMethodsRejectUnknownFields 新方法一律严格解码：夹带任意命令字段必须本地拒绝。
func TestDBMethodsRejectUnknownFields(t *testing.T) {
	injections := []string{
		`{"db":0,"command":"FLUSHALL"}`,
		`{"db":0,"argv":["GET","k"]}`,
		`{"db":0,"script":"return 1"}`,
	}
	for _, m := range dbMethods {
		for _, injection := range injections {
			_, perr := Call(m.method, json.RawMessage(injection), testInstances(), fakeExecutor{})
			if perr == nil || perr.Code != pluginapi.E_INVALID {
				t.Fatalf("%s 接受注入参数 %s：错误=%v", m.method, injection, perr)
			}
			if !strings.Contains(perr.Message, "不接受任意命令") {
				t.Fatalf("%s 错误信息 %q 未说明拒绝理由", m.method, perr.Message)
			}
		}
	}
}

// itoa 是测试内整数转字符串（避免为一行引入 strconv 依赖噪声）。
func itoa(value int) string {
	if value == 0 {
		return "0"
	}
	negative := value < 0
	if negative {
		value = -value
	}
	digits := make([]byte, 0, 8)
	for value > 0 {
		digits = append([]byte{byte('0' + value%10)}, digits...)
		value /= 10
	}
	if negative {
		return "-" + string(digits)
	}
	return string(digits)
}
