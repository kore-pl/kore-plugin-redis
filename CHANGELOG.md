# Changelog

## [Unreleased]

## [0.8.1] - 2026-12-24

### 变更

- 抬 `requires_kore` 上界至 `<0.3.0`，兼容内核 0.2.0；按 RELEASE.md §1 因 `info.json` 改变 dist sha 做 patch bump。

## v0.8.0 — 2026-12-04

### Feat / Redis 软件与实例生命周期（minor）

- feat(实例生命周期): 新增 `server.start` / `stop` / `restart` / `reload` / `enable` / `disable`。低权插件经内核 root-action 通道执行 `systemctl <verb> <unit>`，unit 由实例 `service` 字段或 `KORE_REDIS_SERVICE` 指定，未指定时按 `redis-server`/`redis`/`valkey` 探测；受保护单元在插件侧与内核形状层双重拒绝
- feat(回读校验): 每个启停动作后回读 `systemctl is-active` / `is-enabled`，期望状态不符即 `E_UPSTREAM`
- feat(日志排查): 新增 `server.logs`（`journalctl -u <unit> -n <lines>`，只读，上限 1000）
- feat(配置持久化): 新增 `config.rewrite`（`CONFIG REWRITE`），把白名单内的运行时配置写回 `redis.conf`；命令白名单新增受控的 `CONFIG REWRITE`
- chore(定位校正): 键值数据方法保留为次级数据工作台，不参与软件生命周期对标；插件核心对象改为 Redis 软件与实例
- chore: 版本 `0.7.0 → 0.8.0`，`info.json` / `manifest.json` 同步；`requires_kore` 提升到 `>=0.1.15 <0.2.0`，新增 6 条 `systemctl-*` root_actions
- refactor: systemd/journalctl 调用隔离到 `internal/redislife`，保持 `redisop` 无 `os/exec` 的安全约束

## v0.7.0 — 2026-12-01

### Feat / 逻辑库与分类型键管理（minor）

> 本轮是「插件形态纠偏」：竞品（宝塔 Redis 页，`kore/.agents/verify/db-parity-gap.md` §1.2 BT-R）明确有 DB0–DB15 逻辑库切换、Key/TTL 增删改、清库；我方此前 21 个方法只有 `get`/`set` 字符串与 `keys` 扫描，**没有 db 参数、没有结构化 Key 编辑器**。补齐 9 个方法 + 前端逻辑库选择器与分类型键面板。

- feat: `redis.dbList` —— 列出 DB0–DB15 各库键数、键总数、默认库与服务端 `databases` 实测值（`CONFIG GET databases`，被禁用时降级 0=未知，不失败）。
- feat: `redis.dbSelect` —— 校验逻辑库可用并回读该库键数与前 5 个键名（本插件为短连接无状态，选库由后续方法显式带 `db`）。
- feat: `redis.keyScan` —— **指定库**内按 `pattern` + `type` 分页扫描：`page`/`page_size`（默认 50、上限 200）、`count`（SCAN COUNT 提示，默认 100、上限 1000）、`type ∈ string/hash/list/set/zset/stream`（`all` 或省略=不过滤）；返回 `total`（该库 DBSIZE）、`scanned`、`truncated`、`has_more`；单次最多访问 20000 键，超出标记 `truncated`。
- feat: `redis.keyValue` —— 读**分类型结构化值**：`string_value` / `hash[{field,value}]`（字段排序）/ `list[]` / `set[]` / `zset[{member,score}]` 互斥填充，附 `length`（`STRLEN`/`HLEN`/`LLEN`/`SCARD`/`ZCARD` 精确基数，不受显示截断影响）、`ttl_s`、`persistent`；`type` 与实际类型不一致返回 `E_INVALID`。
- feat: `redis.keySet` —— 指定库内按类型写入；`replace:true` 先 `DEL` 再重建，消除 `HSET`/`RPUSH`/`SADD`/`ZADD` 增量语义残留；`replace:false` 沿用增量写；类型冲突时提示「传 replace:true 重建」。
- feat: `redis.keyDelete` —— 指定库内批量删除，沿用 **100 键上限**、重复键拒绝、单键 ≤1024 字节；结果回显 `instance`/`db`/`deleted`/`keys`。
- feat: `redis.keyTtl` —— 指定库内设置或清除 TTL：正整数秒设置（上限 10 年）、`-1` 清除（走 `PERSIST`）；`0` 与 `< -1` 拒绝并说明替代做法。
- feat: `redis.keyRename` —— 指定库内重命名；默认 `RENAMENX`（目标已存在则 `renamed=false` + `target_existed=true` + hint），覆盖必须 `nx:false` **且** `confirm:true`。
- feat: `redis.dbFlush` —— **受控清库**：两级确认（`confirm:true` 开关 + `confirm_text` 必须逐字等于 `FLUSHDB <db>`）+ `audit_note`（2–200 字，原样回显证明审计落账），只发送 `FLUSHDB ASYNC`（异步释放，不阻塞主线程）；声明 `system:admin`。
- security: 逻辑库索引**强制 0–15**（服务端 `databases` 调大也先按 0–15 收口，越界 `E_INVALID` 并说明原因）；传输面白名单新增 `DBSIZE`/`EXISTS`/`STRLEN`/`HLEN`/`LLEN`/`SCARD`/`ZCARD`/`FLUSHDB`，其中 `FLUSHDB` **只允许 `ASYNC` 形态**、裸 `FLUSHDB` 本地拒绝；`CONFIG GET` 读白名单新增只读诊断项 `databases`（写白名单不变，仍只有 3 项）。
- security: 9 个新方法一律走 `decodeStrictParams` 严格解码，夹带 `command`/`argv`/`script` 等字段返回 `E_INVALID` 并说明「不接受任意命令参数」。
- test: 新增 `internal/redisop/dbkeys_test.go`（13 个用例）——方法面注册与计数、成功路径、库范围 -1/16/99 拒绝与 0/15 放行、批量删除 101/100/重复/超长/空、`dbFlush` 两级确认 6 种缺项全部在触达执行面前拒绝 + 合法请求库号与 audit_note 正确、分页上限与 type 枚举、TTL 边界、rename nx 默认与覆盖门控、注入字段拒绝。
- test: 故障注入矩阵从 19 方法扩到 **28 方法**；能力一致性期望表 21 → **30 条**（只读 15 / 写 15），双向断言与只读计数同步。
- test: E2E 新增步骤 11a–11h，对真实 `redis:7-alpine` 容器验证 `dbList`（16 库）→ `dbSelect db=1` → `keySet hash` → `keyValue` → `keyScan` → `keyTtl` → `keyRename` → `keyDelete`，全部 exit 0。
- chore: 版本 0.7.0（`info.json` / `manifest.json` 同步）；`info.json` 新增 `methods` 完整方法清单（30 条，含 `config.get`/`config.set`）。

## v0.6.2 — 2026-12-01

### Fix / 错误文案（patch）

- fix: 超时路径统一接线 `timeoutError(d)`——命令读写 deadline、TCP 建连超时、`AUTH` / `SELECT` 超时一律返回 `E_UPSTREAM`，文案为「操作超时（<实际生效时长>），已断开 Redis 连接」+ 可操作提示（检查网络连通性与 Redis 负载，或调大实例配置项 `timeout_s` 后重试），并附底层错误原文；`OpError` 增加 `Unwrap`，底层 `os.ErrDeadlineExceeded` 可被 `errors.Is` 检出（不吞底错）。
- fix: 普通连接失败（拒绝 / 不可达 / 认证失败 / 选库失败）文案保持不变，不混入超时文案。
- test: 新增超时单测——假连接验证命令超时文案「操作超时（2s）」与 `errors.Is` 底错；真实 TCP 静默上游验证 `timeout_s=1` 到点返回统一文案（时长取自实际生效值）；连接拒绝用例补文案回归断言。真实故障用例断言同步统一文案，保留原生 `i/o timeout`、断开与进程回收断言。
- chore: 版本 0.6.2（`info.json` / `manifest.json` 同步）。

## v0.6.1 (oss-standard) — 2026-11-25

### Docs / 配置（patch）

- 完善开源工程标准化：新增简体中文 / English / Español / Français / Deutsch / Русский / Português 七语言文档（`docs/DETAIL*.md`、`locale/*.json`），README 顶部加语言切换行；新增 `SECURITY.en.md`、`.github/dependabot.yml`、`.github/CODEOWNERS`。
- 补充 Git Flow 分支模型与 SSH 签名 tag 约定（`CONTRIBUTING.md`），创建本地 `develop` 分支（不推送）。
- 本地配置 SSH 签名并打 `v0.6.1` 签名 tag；历史 tag 不改动、不重签、不推送。

## 0.6.0 (2026-11-23)

- feat: `redis.rename` —— 键重命名，走 `RENAME` / `RENAMENX`；**默认 `nx=true` 防覆盖**，目标已存在时返回 `renamed=false` + `target_existed=true` + 人话 hint；要覆盖必须显式 `nx:false` **且** `confirm:true`
- feat: `redis.move` —— 同实例跨 db 迁移（`MOVE`）；目标库已有同名键或源键不存在时按 Redis 语义返回 `moved=false` + hint（不覆盖、不踢键）
- feat: `redis.copy` —— 键复制（`COPY`，可选 `db` 跨库、`replace` 覆盖）；**默认不覆盖**，`replace:true` 必须同时 `confirm:true`，`dest_db=-1` 表示同库复制
- security: 三个方法一律 `system:admin`；**拒绝跨实例搬运**（不开放 `MIGRATE`，错误信息指引用 `redis.get` 读值写入或导出导入）
- security: 大键保护——`MEMORY USAGE` 超过 8 MiB 时 `rename` / `copy` 必须 `confirm:true` 并提示可能阻塞（大小取不到时放行，老版本 Redis 无 `MEMORY USAGE`）
- test: nx 默认语义、覆盖需 confirm、moved=false/copied=false 结果、大键门控（含大小未知放行）、参数校验（空键/同名/非法 db）、跨实例拒绝、方法级能力一致性（21 条）

## 0.5.1 (2026-11-23)

- feat: 凭据优先读内核注入的 `REDISCLI_AUTH`（ADR-0026 / §3.5 #8）——默认实例在内核注入该变量时**直接用、不再读插件 config 口令**；变量缺失时回落 `password` → `password_env`，老部署零改动
- feat: `redis.instances` 每项新增只读诊断 `credential_source ∈ kernel_env | plugin_config | none`（不含任何口令内容），用于回答「这次连的是哪把钥匙」
- security: 内核注入只作用于默认实例——多实例的其它实例各有自己的 config 口令，绝不被默认实例凭据覆盖；口令仍只经 `AUTH` 传输，不落日志、不回显、不落盘，`config.get` 口令字段继续打码
- test: 内核 env 存在时 config 口令零读取（可计数 seam）、缺失回落 `password` / `password_env`、三态、非默认实例不继承内核凭据、连接路径零读 config、`instances` 响应无明文断言

## 0.5.0 (2026-11-23)

- feat: **方法级能力声明** `info.json.method_capabilities` 共 18 条（16 业务 + `config.get` / `config.set`）——只读 11 个方法声明 `system:read`（`config.get` 在内），写类 7 个声明 `system:admin`（`config.set` 在内）。未声明的方法会回退插件级 `system:admin`，导致"看个配置也进 admin 审计"（PLUGIN-MATURITY §3.5 #12）
- feat: `redis.set` —— 写入/编辑键值：string→`SET`（`ttl_s` 用 `EX` 原子生效）、hash→`HSET`、list→`RPUSH`、set→`SADD`、zset→`ZADD`；`type` 省略时沿用键既有类型（键不存在要求显式类型，类型冲突 `E_INVALID`）；返回 `{key,type,written,ttl_s}`。单值 ≤1 MiB、单次 ≤1000 元素且总载荷 ≤4 MiB
- feat: `redis.ttl` —— 只读 TYPE+TTL（-1 永久 / 0 即将过期 / >0 剩余秒 + `persistent` / `expires_at`）；键不存在或并发删除 `E_NOTFOUND`
- feat: `redis.expire` —— 改 TTL，只接受正整数秒（上限 10 年），0/负数/超限 `E_INVALID` 并指向 `redis.persist` / `redis.ttl`；键不存在 `E_NOTFOUND`
- feat: `redis.persist` —— 去掉 TTL（去 TTL 的唯一入口，避免 `EXPIRE 0` 二义性）；本来无 TTL 时 `persisted=false`
- feat: `redis.bgsave` —— 后台 RDB 落盘（只发 `BGSAVE`，**不提供阻塞式 `SAVE`**）；已有落盘任务时 `E_UPSTREAM` + 稍后重试提示
- feat: `redis.serverConfig.get` / `redis.serverConfig.set` —— 服务端参数只开放白名单三项：`maxmemory` / `maxmemory-policy` / `timeout`；set 后回读实际生效值并列出 `changed`；`dir` / `dbfilename` / `appendonly` / `save` / `requirepass` 等返回 `E_UNSUPPORTED` + 原因
- feat: 配置契约补 `db`（连接后 `SELECT`，默认 0）与 `timeout_s`（建连与单次命令超时 1–30 秒，默认 5），连接级设置对全部实例生效
- security: **三层命令白名单**（`internal/redisop/whitelist.go`）：方法面只注册 16 个业务方法、无任意命令/脚本入口；参数面新增方法严格解码拒绝未知字段（夹带 `command`/`argv`/`script` 显式 `E_INVALID`）；传输面每条 RESP 命令发出前校验命令名与危险子命令，白名单外本地拒绝（`FLUSHALL` / `FLUSHDB` / `EVAL` / `EVALSHA` / `SCRIPT` / `FUNCTION` / `SHUTDOWN` / `KEYS` / `SAVE` / `DEBUG` / `MONITOR` / `ACL` / `MODULE` / `CLUSTER` / `MIGRATE` / `SWAPDB` / `SLAVEOF` / `REPLICAOF`），错误信息说明原因与替代做法
- test: capability 声明 vs 实现双向断言（表驱动，18 条 + `config.get`/`config.set` 单独断言 + manifest 同步）；TTL 三态边界（-1/0/正数）与非法 TTL；写入成功/失败/类型冲突/上限；危险命令与危险参数拒绝（含「命令未到达假服务端」的传输面证明）；`db`/`timeout_s` 校验与传播；故障注入矩阵从 9 方法扩到 16 方法
- docs: README 协议面补 7 个新方法契约、配置表补 `db`/`timeout_s`、安全章节改写为三层白名单、故障矩阵同步为 16 方法

## 0.4.0 (2026-11-23)

- feat: `redis.persistence` —— 持久化状态（`INFO persistence`）：`aof_enabled` / `aof_last_write_status` / `aof_size`（映射 `aof_current_size`）/ `rdb_last_save_time` / `rdb_changes_since_save` / `rdb_bgsave_in_progress`
- feat: `redis.memory` —— 内存策略（`INFO memory` + `INFO stats` + `CONFIG GET maxmemory-policy`）：`used` / `peak` / `maxmemory` / `maxmemory_policy`（八种淘汰策略枚举原样透传）/ `fragmentation_ratio` / `eviction_keys`；实例禁用 `CONFIG` 时策略降级空串不失败
- feat: `redis.slowlog` —— 慢查询（`SLOWLOG GET <limit>`，默认 50 / 上限 1000）：`entries[{id,ts,duration_us,command,args_summary}]`；单个参数按字符截断 128 加 `…`、最多 16 个参数（防大值刷屏），形状异常条目跳过
- feat: `redis.keyInfo` —— 单键详情（`TYPE`/`TTL`/`MEMORY USAGE`/`OBJECT ENCODING` 单条 pipeline，O(1)）：替代前端经 `redis.get` 盲取值的用法；Redis < 4.0 降级 `memory_bytes=0`、`encoding=""`；全程不使用 DEBUG 系列命令
- test: INFO persistence/memory 真实格式解析、CONFIG GET 扁平数组取值、八种策略枚举透传、SLOWLOG 条目解析与大值截断（128 字符 + 多字节）、keyInfo pipeline 顺序 / 缺键 E_NOTFOUND / 老版本降级单测；故障注入矩阵从 5 方法扩到 9 方法
- docs: README 协议面补四方法契约与降级语义

## 0.3.0 (2026-11-23)

- feat: 配置契约新增敏感字段 `password`（只存本机 0600 文件，`config.get` 只回 `***`，`config.set` 收到 `***` 保留原值）；主实例直连密码优先于 `password_env`，旧环境变量路径继续兼容
- test: 密码掩码/占位保留与直连密码优先的环境变量回退单测
- build: 位级可复现打包（stage chmod + tar --mode 归一、size_bytes 收敛），二进制改嵌 manifest.json，消除同版本 sha 漂移

## 0.2.0 (2026-11-23)

- feat: 真实连接 Redis（去 `noopExecutor`）——标准库最小 RESP 客户端，支持 `AUTH`、`PING`、`INFO`、`SCAN`、`TYPE`、`TTL`、`GET`、`HGETALL`、`LRANGE`、`SMEMBERS`、`ZRANGE`、`DEL`；不引入 Redis 客户端库，不依赖 `redis-cli`
- feat: `redis.instances` 对每个实例 PING + INFO server，返回 `reachable/version/uptime_s/error`
- feat: `redis.info` 解析 INFO 全量为 `server/clients/memory/stats/persistence/keyspace` 显式结构
- feat: `redis.keys` 用 SCAN 游标遍历（不用阻塞式 KEYS），逐键 TYPE/TTL；`limit` 默认 200、`truncated` 标记截断
- feat: `redis.get` 按类型分派读取（string/hash/list/set/zset），集合类封顶 100 项；缺失键返回 `E_NOTFOUND`
- feat: `redis.delete` 单次最多 100 键，返回实际删除数
- feat: 统一插件配置契约（`redis.config.get` / `redis.config.set`）——主实例 `host/port/password_env` + 标量列表附加实例；0600 原子写、保存即生效、敏感值不落盘
- security: 密码只从环境变量读取，经 RESP `AUTH` 传输，不进 argv / 配置文件 / 日志 / 响应；上游错误回显密码时脱敏为 `***`
- security: 不提供 `FLUSHALL` / `FLUSHDB` / `CONFIG SET` / `SHUTDOWN` 等危险命令与任意命令入口
- test: RESP 编解码单测、假 RESP 服务端协议测试（AUTH/SCAN pipeline/类型分派/密码脱敏）、参数与实例校验单测、真实 docker E2E（真实插件二进制 + UDS 握手 + config.set + 五方法全流程）
- chore: 移除骨架期的 `redis.scan` / 内存策略 / 前缀校验参数（方法面按真实管理契约重建）

## 0.1.0 (2026-11-22)

- feat: 新建 redis 管理插件骨架，复用 kore.plugin.v1 握手与会话循环
- feat: redis.instances / redis.scan 方法级参数校验与结构化结果——内存策略枚举（allkeys-lru/noeviction 等 8 种）+ key 前缀字面前缀校验，管理用户已有 Redis，不内置 redis-server、内核零依赖
- feat: 四类故障注入测试（kill -9 / 超时 / 磁盘满 / cgroup 超限），验证方法级错误返回与无故障反证
- build: 确定性打包（--sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner + gzip -9n + chmod 归一）
