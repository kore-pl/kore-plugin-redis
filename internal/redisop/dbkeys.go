package redisop

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/pengtang1024/kore/pkg/pluginapi"
)

// 逻辑库（DB0–DB15）与分类型键管理方法面。
//
// 这批方法补的是「插件形态」而不是再多几个 raw 操作：
//   - redis.dbList   列出 Redis 默认 16 个逻辑库的键数与配置库数；
//   - redis.keyScan  在指定库里按 pattern / type 分页扫描（带 SCAN COUNT 提示）；
//   - redis.keyValue 读指定库里一个键的分类型结构化值（不是一段 JSON 文本）；
//   - redis.keySet   在指定库里按类型写入（string/hash/list/set/zset，可整体替换）；
//   - redis.keyDelete 指定库内批量删除（沿用 100 键上限）；
//   - redis.keyTtl   指定库内设置/清除 TTL（seconds=-1 表示去掉 TTL）；
//   - redis.keyRename 指定库内重命名（默认 RENAMENX 不覆盖）；
//   - redis.dbFlush  清空指定逻辑库：两级确认 + audit_note 审计，只发 FLUSHDB ASYNC。
//
// 与既有 redis.keys / redis.get / redis.set / redis.delete / redis.expire 的关系：
// 老方法作用于「实例配置里的 db」且没有类型过滤与分页；新方法显式带 db，供前端
// DB0–DB15 选择器使用。老方法保留兼容（不删能力），新方法不转发用户输入当命令名。

// maxLogicalDB 是本插件允许访问的最大逻辑库索引：Redis 默认 databases=16（0–15）。
// 服务端调大 databases 时这里仍按 0–15 收口，超出返回 E_INVALID 并提示改配置。
const maxLogicalDB = 15

// keyScan 的分页与扫描预算。
const (
	defaultScanPageSize = 50
	maxScanPageSize     = 200
	defaultScanCount    = 100
	maxScanCount        = 1000
	// maxScanVisited 是单次 keyScan 最多访问的键数（跨页累计），防「翻到很后面」把
	// 一次调用变成全库遍历；命中即返回 truncated=true 并让调用方缩小 pattern。
	maxScanVisited = 20000
)

// keyTypes 是 keyScan 的类型过滤枚举；空串与 "all" 表示不过滤。
var keyTypes = map[string]struct{}{
	"string": {}, "hash": {}, "list": {}, "set": {}, "zset": {},
	"stream": {},
}

// DBEntry 是一个逻辑库的键数。
type DBEntry struct {
	Index int   `json:"index"`
	Keys  int64 `json:"keys"`
}

// DBListResult 是 redis.dbList 的结果；Databases 固定 0–15（Redis 默认库数）。
// Configured 是服务端 CONFIG GET databases 的实测值（CONFIG 被禁用时为 0，表示未知）。
type DBListResult struct {
	Instance   string    `json:"instance"`
	Databases  []DBEntry `json:"databases"`
	TotalKeys  int64     `json:"total_keys"`
	DefaultDB  int       `json:"default_db"`
	Configured int       `json:"configured_databases"`
}

// DBSelectResult 是 redis.dbSelect 的结果：验证指定逻辑库可用并返回其键数与示例键。
// 本插件是无状态的短连接，选择库由后续每个方法显式携带 db 参数完成；
// dbSelect 负责在切换前告诉前端「这个库存在、有多少键」，避免选到不存在的库。
type DBSelectResult struct {
	Instance  string   `json:"instance"`
	DB        int      `json:"db"`
	Available bool     `json:"available"`
	Keys      int64    `json:"keys"`
	Samples   []string `json:"samples"`
}

// KeyScanResult 是 redis.keyScan 的一页结果；Total 是该库 DBSIZE 的键总数。
type KeyScanResult struct {
	Instance  string     `json:"instance"`
	DB        int        `json:"db"`
	Keys      []KeyEntry `json:"keys"`
	Page      int        `json:"page"`
	PageSize  int        `json:"page_size"`
	Total     int64      `json:"total"`
	Scanned   int        `json:"scanned"`
	Truncated bool       `json:"truncated"`
	HasMore   bool       `json:"has_more"`
}

// KeyValueResult 是 redis.keyValue 的分类型结构化值：按 Type 只填对应字段，
// 其余字段为空。全部是显式字段，不用 object / any（G-24）。
type KeyValueResult struct {
	Instance    string      `json:"instance"`
	DB          int         `json:"db"`
	Key         string      `json:"key"`
	Type        string      `json:"type"`
	TTLS        int64       `json:"ttl_s"`
	Persistent  bool        `json:"persistent"`
	Length      int64       `json:"length"`
	StringValue *string     `json:"string_value"`
	Hash        []HashField `json:"hash"`
	List        []string    `json:"list"`
	Set         []string    `json:"set"`
	ZSet        []ZSetEntry `json:"zset"`
	Truncated   bool        `json:"truncated"`
}

// KeySetResult 是 redis.keySet 的结果；Replace 表示写入前是否整体替换了旧键。
type KeySetResult struct {
	Instance string `json:"instance"`
	DB       int    `json:"db"`
	Key      string `json:"key"`
	Type     string `json:"type"`
	Written  int64  `json:"written"`
	TTLs     int64  `json:"ttl_s"`
	Replace  bool   `json:"replace"`
}

// KeyDeleteResult 是 redis.keyDelete 的结果：比通用 DeleteResult 多回显 instance/db，
// 让前端能确认「删的是哪个库里的键」而不是只看删除计数。
type KeyDeleteResult struct {
	Instance string   `json:"instance"`
	DB       int      `json:"db"`
	Deleted  int64    `json:"deleted"`
	Keys     []string `json:"keys"`
}

// KeyTTLResult 是 redis.keyTtl 的结果；seconds=-1 表示清除 TTL。
type KeyTTLResult struct {
	Instance string `json:"instance"`
	DB       int    `json:"db"`
	Key      string `json:"key"`
	TTLs     int64  `json:"ttl_s"`
	Cleared  bool   `json:"cleared"`
}

// KeyRenameResult 是 redis.keyRename 的结果（默认 RENAMENX，目标已存在则重命名失败）。
type KeyRenameResult struct {
	Instance      string `json:"instance"`
	DB            int    `json:"db"`
	Key           string `json:"key"`
	NewKey        string `json:"new_key"`
	Renamed       bool   `json:"renamed"`
	TargetExisted bool   `json:"target_existed"`
	NX            bool   `json:"nx"`
	Hint          string `json:"hint,omitempty"`
}

// DBFlushResult 是 redis.dbFlush 的结果；AuditNote 原样回显，用于确认审计已记录。
type DBFlushResult struct {
	Instance  string `json:"instance"`
	DB        int    `json:"db"`
	Flushed   bool   `json:"flushed"`
	Async     bool   `json:"async"`
	AuditNote string `json:"audit_note"`
	Message   string `json:"message"`
}

// 方法入参形状：字段显式（G-24），全部用严格解码拒绝未知字段。
type dbListParams struct {
	Instance string `json:"instance"`
}

type keyScanParams struct {
	Instance string `json:"instance"`
	DB       int    `json:"db"`
	Pattern  string `json:"pattern"`
	Type     string `json:"type"`
	Page     int    `json:"page"`
	PageSize int    `json:"page_size"`
	Count    int    `json:"count"`
}

// dbSelectParams 只带 instance + db（与 keyScan 的形状不同，单独定形以免误用分页字段）。
type dbSelectParams struct {
	Instance string `json:"instance"`
	DB       int    `json:"db"`
}

type keyValueParams struct {
	Instance string `json:"instance"`
	DB       int    `json:"db"`
	Key      string `json:"key"`
	Type     string `json:"type"`
}

type keySetParams struct {
	Instance string          `json:"instance"`
	DB       int             `json:"db"`
	Key      string          `json:"key"`
	Type     string          `json:"type"`
	Value    json.RawMessage `json:"value"`
	TTLs     *int64          `json:"ttl_s"`
	Replace  bool            `json:"replace"`
}

type keyDeleteParams struct {
	Instance string   `json:"instance"`
	DB       int      `json:"db"`
	Keys     []string `json:"keys"`
}

// keyTTLParams 用指针区分「没传 seconds」与「seconds=0」。
type keyTTLParams struct {
	Instance string `json:"instance"`
	DB       int    `json:"db"`
	Key      string `json:"key"`
	Seconds  *int64 `json:"seconds"`
}

type keyRenameParams struct {
	Instance string `json:"instance"`
	DB       int    `json:"db"`
	Key      string `json:"key"`
	NewKey   string `json:"new_key"`
	NX       *bool  `json:"nx"`
	Confirm  bool   `json:"confirm"`
}

// dbFlushParams 是两级确认 + 审计的入参：confirm 是开关，confirm_text 是口令短语，
// audit_note 是操作原因。三者缺一不可，且短语必须逐字等于 "FLUSHDB <db>"。
type dbFlushParams struct {
	Instance    string `json:"instance"`
	DB          int    `json:"db"`
	Confirm     bool   `json:"confirm"`
	ConfirmText string `json:"confirm_text"`
	AuditNote   string `json:"audit_note"`
}

// validateLogicalDB 校验逻辑库索引：必须是 0–15 的整数。
func validateLogicalDB(db int) *pluginapi.Error {
	if db < 0 || db > maxLogicalDB {
		return invalid(fmt.Sprintf("db=%d 非法：逻辑库索引必须在 0-%d（Redis 默认 databases=16）；"+
			"服务端调大 databases 后仍需在 Redis 配置里确认库的存在", db, maxLogicalDB))
	}
	return nil
}

// validateKeyTypeFilter 校验 keyScan 的类型过滤值。
func validateKeyTypeFilter(keyType string) *pluginapi.Error {
	if keyType == "" || keyType == "all" {
		return nil
	}
	if _, ok := keyTypes[keyType]; !ok {
		return invalid("请检查类型 type=" + keyType + " 非法：只允许 string / hash / list / set / zset / stream，或省略表示不过滤")
	}
	return nil
}

// validateKeyType 校验写入/取值必须显式给出的类型。
func validateKeyType(keyType string) *pluginapi.Error {
	if keyType == "" {
		return invalid("缺少 type：string / hash / list / set / zset 必须显式指定，请指定类型后重试")
	}
	if _, ok := setTypes[keyType]; !ok {
		return invalid("请检查类型 type=" + keyType + " 非法：只允许 string / hash / list / set / zset")
	}
	return nil
}

// dbInstance 把实例配置的 DB 覆盖为请求里的逻辑库，后续 dial 会 SELECT 该库。
func dbInstance(instance InstanceConfig, db int) InstanceConfig {
	instance.DB = db
	return instance
}

// callDBList 处理 redis.dbList：列出 0–15 逻辑库的键数（INFO keyspace + CONFIG GET databases）。
func callDBList(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p dbListParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	result, err := exec.DBList(instance)
	if err != nil {
		return nil, classify(err)
	}
	if result.Databases == nil {
		result.Databases = []DBEntry{}
	}
	return encode(result)
}

// callDBSelect 处理 redis.dbSelect：校验库索引可用并回读该库的键数与前几个键名。
func callDBSelect(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p dbSelectParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	if perr := validateLogicalDB(p.DB); perr != nil {
		return nil, perr
	}
	result, err := exec.DBSelect(dbInstance(instance, p.DB))
	if err != nil {
		return nil, classify(err)
	}
	result.Instance = instance.Name
	result.DB = p.DB
	if result.Samples == nil {
		result.Samples = []string{}
	}
	return encode(result)
}

// callKeyScan 处理 redis.keyScan：指定库 + pattern + type 过滤 + 页码分页。
func callKeyScan(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p keyScanParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	if perr := validateLogicalDB(p.DB); perr != nil {
		return nil, perr
	}
	pattern := p.Pattern
	if pattern == "" {
		pattern = "*"
	}
	if perr := validatePattern(pattern); perr != nil {
		return nil, perr
	}
	if perr := validateKeyTypeFilter(p.Type); perr != nil {
		return nil, perr
	}
	page := p.Page
	if page <= 0 {
		page = 1
	}
	if page > 10000 {
		return nil, invalid("page 超过上限 10000，请调小页码后重试")
	}
	pageSize := p.PageSize
	if pageSize <= 0 {
		pageSize = defaultScanPageSize
	}
	if pageSize > maxScanPageSize {
		return nil, invalid(fmt.Sprintf("page_size 超过上限 %d", maxScanPageSize))
	}
	count := p.Count
	if count <= 0 {
		count = defaultScanCount
	}
	if count > maxScanCount {
		return nil, invalid(fmt.Sprintf("count 超过上限 %d", maxScanCount))
	}
	keyType := p.Type
	if keyType == "all" {
		keyType = ""
	}
	result, err := exec.KeyScan(dbInstance(instance, p.DB), pattern, keyType, page, pageSize, count)
	if err != nil {
		return nil, classify(err)
	}
	if result.Keys == nil {
		result.Keys = []KeyEntry{}
	}
	result.Instance = instance.Name
	return encode(result)
}

// callKeyValue 处理 redis.keyValue：返回分类型结构化值 + 元素个数 + TTL。
func callKeyValue(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p keyValueParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	if perr := validateLogicalDB(p.DB); perr != nil {
		return nil, perr
	}
	if perr := validateKey(p.Key); perr != nil {
		return nil, perr
	}
	if p.Type != "" {
		if perr := validateKeyType(p.Type); perr != nil {
			return nil, perr
		}
	}
	result, err := exec.KeyValue(dbInstance(instance, p.DB), p.Key, p.Type)
	if err != nil {
		return nil, classify(err)
	}
	result.Instance = instance.Name
	result.DB = p.DB
	return encode(result)
}

// callKeySet 处理 redis.keySet：指定库内按类型写入；replace=true 时先删旧键再整体写入，
// 避免 HSET/RPUSH/SADD/ZADD 的增量语义留下残值。
func callKeySet(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p keySetParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	if perr := validateLogicalDB(p.DB); perr != nil {
		return nil, perr
	}
	if perr := validateKey(p.Key); perr != nil {
		return nil, perr
	}
	if perr := validateKeyType(p.Type); perr != nil {
		return nil, perr
	}
	ttl, perr := validateWriteTTL(p.TTLs, "ttl_s")
	if perr != nil {
		return nil, perr
	}
	if len(strings.TrimSpace(string(p.Value))) == 0 || string(p.Value) == "null" {
		return nil, invalid("缺少 value：string 用字符串、hash 用 [{field,value}]、list/set 用字符串数组、zset 用 [{member,score}]，请按上述格式填写 value")
	}
	if _, opErr := parseSetPayload(p.Type, p.Value); opErr != nil {
		return nil, toProtocolError(opErr, "redis.keySet")
	}
	request := SetRequest{Key: p.Key, Type: p.Type, TTLs: ttl, Value: p.Value}
	result, err := exec.KeySet(dbInstance(instance, p.DB), request, p.Replace)
	if err != nil {
		return nil, classify(err)
	}
	result.Instance = instance.Name
	result.DB = p.DB
	return encode(result)
}

// callKeyDelete 处理 redis.keyDelete：指定库内批量删除，沿用 100 键上限与去重校验。
func callKeyDelete(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p keyDeleteParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	if perr := validateLogicalDB(p.DB); perr != nil {
		return nil, perr
	}
	if len(p.Keys) == 0 {
		return nil, invalid("keys 不能为空，请填写键名后重试")
	}
	if len(p.Keys) > maxDeleteKeys {
		return nil, invalid(fmt.Sprintf("keys 超过上限 %d（批量删除请分批执行）", maxDeleteKeys))
	}
	seen := make(map[string]struct{}, len(p.Keys))
	for _, key := range p.Keys {
		if perr := validateKey(key); perr != nil {
			return nil, perr
		}
		if _, duplicate := seen[key]; duplicate {
			return nil, invalid("keys 含重复键，请去重后重试: " + key)
		}
		seen[key] = struct{}{}
	}
	result, err := exec.KeyDelete(dbInstance(instance, p.DB), p.Keys)
	if err != nil {
		return nil, classify(err)
	}
	result.Instance = instance.Name
	result.DB = p.DB
	if result.Keys == nil {
		result.Keys = []string{}
	}
	return encode(result)
}

// callKeyTTL 处理 redis.keyTtl：seconds>0 设置过期，seconds=-1 清除 TTL（永久保留）。
func callKeyTTL(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p keyTTLParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	if perr := validateLogicalDB(p.DB); perr != nil {
		return nil, perr
	}
	if perr := validateKey(p.Key); perr != nil {
		return nil, perr
	}
	if p.Seconds == nil {
		return nil, invalid("缺少必填参数 seconds：正整数设置过期秒数，-1 表示清除 TTL（永久保留），请补充该参数后重试")
	}
	seconds := *p.Seconds
	if seconds == 0 {
		return nil, invalid("seconds=0 无意义：设置过期请传正整数；清除 TTL 请传 -1")
	}
	if seconds < 0 && seconds != -1 {
		return nil, invalid(fmt.Sprintf("seconds=%d 非法：只接受正整数或 -1（清除 TTL）", seconds))
	}
	if seconds > maxTTLSeconds {
		return nil, invalid(fmt.Sprintf("seconds=%d 超过上限 %d 秒（10 年）", seconds, maxTTLSeconds))
	}
	result, err := exec.KeyTTL(dbInstance(instance, p.DB), p.Key, seconds)
	if err != nil {
		return nil, classify(err)
	}
	result.Instance = instance.Name
	result.DB = p.DB
	return encode(result)
}

// callKeyRename 处理 redis.keyRename：默认 RENAMENX 不覆盖；覆盖需 nx:false + confirm:true。
func callKeyRename(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p keyRenameParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	if perr := validateLogicalDB(p.DB); perr != nil {
		return nil, perr
	}
	if perr := validateKey(p.Key); perr != nil {
		return nil, perr
	}
	if perr := validateKey(p.NewKey); perr != nil {
		return nil, perr
	}
	if p.Key == p.NewKey {
		return nil, invalid("new_key 不能与 key 相同（改名目标必须是不同的键），请换一个目标键名后重试")
	}
	nx := true
	if p.NX != nil {
		nx = *p.NX
	}
	if !nx && !p.Confirm {
		return nil, invalid("覆盖已有键不可恢复：nx:false 必须同时传 confirm:true，请确认后再提交")
	}
	result, err := exec.KeyRename(dbInstance(instance, p.DB), p.Key, p.NewKey, nx)
	if err != nil {
		return nil, classify(err)
	}
	result.Instance = instance.Name
	result.DB = p.DB
	return encode(result)
}

// dbFlushConfirmText 是第二级确认短语：必须逐字等于 "FLUSHDB <db>"。
func dbFlushConfirmText(db int) string {
	return "FLUSHDB " + strconv.Itoa(db)
}

// callDBFlush 处理 redis.dbFlush：两级确认（confirm 开关 + 逐字短语）+ audit_note，
// 只发送 FLUSHDB ASYNC（异步释放，不阻塞主线程）；方法能力声明为 system:admin。
func callDBFlush(raw json.RawMessage, instances []InstanceConfig, exec Executor) (json.RawMessage, *pluginapi.Error) {
	var p dbFlushParams
	if perr := decodeStrictParams(raw, &p); perr != nil {
		return nil, perr
	}
	instance, perr := findInstance(instances, p.Instance)
	if perr != nil {
		return nil, perr
	}
	if perr := validateLogicalDB(p.DB); perr != nil {
		return nil, perr
	}
	if !p.Confirm {
		return nil, invalid("清空逻辑库不可恢复：第一级确认请传 confirm=true")
	}
	want := dbFlushConfirmText(p.DB)
	if strings.TrimSpace(p.ConfirmText) != want {
		return nil, invalid("第二级确认短语不匹配，请核对后重试：confirm_text 必须逐字等于 \"" + want + "\"")
	}
	note := strings.TrimSpace(p.AuditNote)
	if note == "" {
		return nil, invalid("请填写 audit_note（操作原因，至少 2 个字符），本次清库会写入审计日志")
	}
	if len([]rune(note)) < 2 {
		return nil, invalid("audit_note 至少 2 个字符：说明为什么清空这个库，请补充说明后重试")
	}
	if len([]rune(note)) > 200 {
		return nil, invalid("audit_note 超过 200 字符上限，请精简说明后重试")
	}
	result, err := exec.DBFlush(dbInstance(instance, p.DB))
	if err != nil {
		return nil, classify(err)
	}
	result.Instance = instance.Name
	result.DB = p.DB
	result.AuditNote = note
	return encode(result)
}
