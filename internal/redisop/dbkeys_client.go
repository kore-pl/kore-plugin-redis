package redisop

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/pengtang1024/kore/pkg/pluginapi"
)

// 逻辑库与分类型键管理的 RESP 执行面（对应 dbkeys.go 的方法面）。
//
// 全部走固定命令：SELECT / DBSIZE / SCAN / TYPE / TTL / GET / HGETALL / LRANGE /
// SMEMBERS / ZCARD / LLEN / HLEN / SCARD / DEL / SET / HSET / RPUSH / SADD / ZADD /
// EXPIRE / PERSIST / RENAMENX / FLUSHDB。没有任何「用户输入拼成命令名」的路径。

// DBList 读取 0–15 逻辑库的键数：先 CONFIG GET databases 探测库数，再 INFO keyspace 解析
// dbN 行；CONFIG 被禁用（云托管）时库数降级为 0（未知），仍返回 0–15 的键数视图。
func (c *Client) DBList(instance InstanceConfig) (DBListResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return DBListResult{}, err
	}
	defer func() { _ = conn.Close() }()

	configured := 0
	if reply, err := conn.do("CONFIG", "GET", "databases"); err == nil {
		if values, ok := asArray(reply); ok && len(values) >= 2 {
			if text, ok := asString(values[1]); ok {
				if parsed, err := strconv.Atoi(text); err == nil && parsed > 0 {
					configured = parsed
				}
			}
		}
	}

	reply, err := conn.do("INFO", "keyspace")
	if err != nil {
		return DBListResult{}, upstreamError(err, "INFO keyspace 失败")
	}
	text, ok := asString(reply)
	if !ok {
		return DBListResult{}, opErrorf(pluginapi.E_UPSTREAM, "INFO keyspace 返回非字符串")
	}
	counts := parseKeyspaceCounts(text)

	limit := maxLogicalDB + 1
	if configured > 0 && configured < limit {
		limit = configured
	}
	entries := make([]DBEntry, 0, limit)
	total := int64(0)
	for index := 0; index < limit; index++ {
		keys := counts[index]
		total += keys
		entries = append(entries, DBEntry{Index: index, Keys: keys})
	}
	return DBListResult{
		Instance:   instance.Name,
		Databases:  entries,
		TotalKeys:  total,
		DefaultDB:  instance.DB,
		Configured: configured,
	}, nil
}

// parseKeyspaceCounts 把 INFO keyspace 的 "db0:keys=1,expires=0,avg_ttl=0" 解析成 index→键数。
func parseKeyspaceCounts(raw string) map[int]int64 {
	counts := make(map[int]int64)
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSuffix(line, "\r")
		if !strings.HasPrefix(line, "db") {
			continue
		}
		name, fields, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		index, err := strconv.Atoi(strings.TrimPrefix(name, "db"))
		if err != nil {
			continue
		}
		for _, part := range strings.Split(fields, ",") {
			key, value, ok := strings.Cut(part, "=")
			if !ok || key != "keys" {
				continue
			}
			if parsed, err := strconv.ParseInt(value, 10, 64); err == nil {
				counts[index] = parsed
			}
		}
	}
	return counts
}

// DBSelect 验证逻辑库可用：DBSIZE 拿键数，再用一条 SCAN 取前几个键名作为示例。
// Redis 只有 16 个逻辑库时 SELECT 到 15 是可用的；超出库数由服务端 SELECT 报错，
// 这里通过 dial 内的 SELECT 失败原样映射为 E_UPSTREAM 并带库号。
func (c *Client) DBSelect(instance InstanceConfig) (DBSelectResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return DBSelectResult{}, err
	}
	defer func() { _ = conn.Close() }()

	keys, err := dbSize(conn)
	if err != nil {
		return DBSelectResult{}, err
	}
	reply, err := conn.do("SCAN", "0", "COUNT", "10")
	if err != nil {
		return DBSelectResult{}, upstreamError(err, "SCAN 失败")
	}
	_, batch, err := parseScanReply(reply)
	if err != nil {
		return DBSelectResult{}, err
	}
	samples := batch
	if len(samples) > 5 {
		samples = samples[:5]
	}
	return DBSelectResult{DB: instance.DB, Available: true, Keys: keys, Samples: samples}, nil
}

// KeyScan 在指定库内分页扫描：SCAN 游标推进到第 (page-1)*pageSize 个命中后收集一页，
// 并对本页键批量取 TYPE/TTL；type 过滤在本地按 TYPE 结果执行（SCAN 无类型参数）。
func (c *Client) KeyScan(instance InstanceConfig, pattern, keyType string, page, pageSize, count int) (KeyScanResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return KeyScanResult{}, err
	}
	defer func() { _ = conn.Close() }()

	total, err := dbSize(conn)
	if err != nil {
		return KeyScanResult{}, err
	}

	skip := (page - 1) * pageSize
	matched := make([]string, 0, pageSize)
	cursor := "0"
	visited := 0
	truncated := false
	scannedHits := 0
	for {
		reply, err := conn.do("SCAN", cursor, "MATCH", pattern, "COUNT", strconv.Itoa(count))
		if err != nil {
			return KeyScanResult{}, upstreamError(err, "SCAN 失败")
		}
		batchCursor, batch, err := parseScanReply(reply)
		if err != nil {
			return KeyScanResult{}, err
		}
		for _, key := range batch {
			visited++
			if visited > maxScanVisited {
				truncated = true
				break
			}
			if keyType != "" {
				typeReply, err := conn.do("TYPE", key)
				if err != nil {
					return KeyScanResult{}, upstreamError(err, "TYPE 失败")
				}
				current, _ := asString(typeReply)
				if current != keyType {
					continue
				}
			}
			if scannedHits < skip {
				scannedHits++
				continue
			}
			matched = append(matched, key)
			scannedHits++
		}
		cursor = batchCursor
		if truncated || len(matched) >= pageSize || cursor == "0" {
			break
		}
	}

	entries, err := c.keyEntries(conn, matched)
	if err != nil {
		return KeyScanResult{}, err
	}
	hasMore := false
	if scannedHits > skip+len(matched) {
		hasMore = true
	}
	if !truncated {
		// 需要知道后面还有没有：本页满了且游标未归零，或已命中数超出本页。
		hasMore = len(matched) >= pageSize
	}
	return KeyScanResult{
		DB:        instance.DB,
		Keys:      entries,
		Page:      page,
		PageSize:  pageSize,
		Total:     total,
		Scanned:   visited,
		Truncated: truncated,
		HasMore:   hasMore,
	}, nil
}

// dbSize 读取当前库的键总数（DBSIZE）。
func dbSize(conn *respConn) (int64, error) {
	reply, err := conn.do("DBSIZE")
	if err != nil {
		return 0, upstreamError(err, "DBSIZE 失败")
	}
	size, ok := asInt(reply)
	if !ok {
		return 0, opErrorf(pluginapi.E_UPSTREAM, "DBSIZE 返回非整数")
	}
	return size, nil
}

// KeyValue 读取指定库里一个键的分类型结构化值：按 TYPE 只填对应字段，
// 元素个数用 LLEN/HLEN/SCARD/ZCARD 精确取（不受 maxValueEntries 截断影响）。
func (c *Client) KeyValue(instance InstanceConfig, key, expectType string) (KeyValueResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return KeyValueResult{}, err
	}
	defer func() { _ = conn.Close() }()

	typeReply, err := conn.do("TYPE", key)
	if err != nil {
		return KeyValueResult{}, upstreamError(err, "TYPE 失败")
	}
	keyType, _ := asString(typeReply)
	if keyType == "" {
		return KeyValueResult{}, opErrorf(pluginapi.E_UPSTREAM, "TYPE 返回空类型")
	}
	if keyType == "none" {
		return KeyValueResult{}, opErrorf(pluginapi.E_NOTFOUND, "key 不存在: %s", key)
	}
	if _, ok := setTypes[keyType]; !ok {
		return KeyValueResult{}, opErrorf(pluginapi.E_UNSUPPORTED, "暂不支持的类型: %s", keyType)
	}
	if expectType != "" && expectType != keyType {
		return KeyValueResult{}, opErrorf(pluginapi.E_INVALID,
			"键 %q 的实际类型是 %s，与请求的 type=%s 不一致", key, keyType, expectType)
	}
	ttl, err := readTTL(conn, key)
	if err != nil {
		return KeyValueResult{}, err
	}
	result := KeyValueResult{Key: key, Type: keyType, TTLS: ttl, Persistent: ttl == -1}

	length, err := c.readKeyLength(conn, key, keyType)
	if err != nil {
		return KeyValueResult{}, err
	}
	result.Length = length

	value, truncated, err := c.readValue(conn, key, keyType)
	if err != nil {
		return KeyValueResult{}, err
	}
	result.Truncated = truncated
	switch keyType {
	case "string":
		if text, ok := value.(string); ok {
			copied := text
			result.StringValue = &copied
		}
	case "hash":
		hash, ok := value.(map[string]string)
		if !ok {
			return KeyValueResult{}, opErrorf(pluginapi.E_UPSTREAM, "HGETALL 结果形状非法")
		}
		result.Hash = hashFieldsSorted(hash)
	case "list":
		if values, ok := value.([]string); ok {
			result.List = values
		}
	case "set":
		if values, ok := value.([]string); ok {
			result.Set = values
		}
	case "zset":
		if entries, ok := value.([]ZSetEntry); ok {
			result.ZSet = entries
		}
	}
	return result, nil
}

// readKeyLength 精确读取集合类键的元素个数；string 返回字节长度。
func (c *Client) readKeyLength(conn *respConn, key, keyType string) (int64, error) {
	command := ""
	switch keyType {
	case "hash":
		command = "HLEN"
	case "list":
		command = "LLEN"
	case "set":
		command = "SCARD"
	case "zset":
		command = "ZCARD"
	case "string":
		reply, err := conn.do("STRLEN", key)
		if err != nil {
			return 0, upstreamError(err, "STRLEN 失败")
		}
		length, ok := asInt(reply)
		if !ok {
			return 0, opErrorf(pluginapi.E_UPSTREAM, "STRLEN 返回非整数")
		}
		return length, nil
	default:
		return 0, nil
	}
	reply, err := conn.do(command, key)
	if err != nil {
		return 0, upstreamError(err, command+" 失败")
	}
	length, ok := asInt(reply)
	if !ok {
		return 0, opErrorf(pluginapi.E_UPSTREAM, "%s 返回非整数", command)
	}
	return length, nil
}

// hashFieldsSorted 把 HGETALL 的映射转成按字段名排序的有序切片，保证结果可复现。
func hashFieldsSorted(hash map[string]string) []HashField {
	fields := make([]HashField, 0, len(hash))
	for field, value := range hash {
		fields = append(fields, HashField{Field: field, Value: value})
	}
	sort.Slice(fields, func(i, j int) bool { return fields[i].Field < fields[j].Field })
	return fields
}

// KeySet 在指定库写入键：replace=true 时先 DEL 再重建（避免集合类增量写留下残值）；
// replace=false 沿用 redis.set 的增量语义（HSET/RPUSH/SADD/ZADD 追加）。
func (c *Client) KeySet(instance InstanceConfig, request SetRequest, replace bool) (KeySetResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return KeySetResult{}, err
	}
	defer func() { _ = conn.Close() }()

	keyType := request.Type
	if keyType == "" {
		resolved, opErr := resolveSetType(conn, request.Key, request.Type)
		if opErr != nil {
			return KeySetResult{}, opErr
		}
		keyType = resolved
	} else {
		typeReply, err := conn.do("TYPE", request.Key)
		if err != nil {
			return KeySetResult{}, upstreamError(err, "TYPE 失败")
		}
		existing, _ := asString(typeReply)
		if existing != "none" && existing != "" && existing != keyType {
			return KeySetResult{}, opErrorf(pluginapi.E_INVALID,
				"键 %q 现有类型 %s 与请求类型 %s 不一致：请改用匹配类型，或传 replace:true 重建该键",
				request.Key, existing, keyType)
		}
	}
	payload, opErr := parseSetPayload(keyType, request.Value)
	if opErr != nil {
		return KeySetResult{}, opErr
	}
	args, opErr := buildSetCommand(request.Key, payload, request.TTLs)
	if opErr != nil {
		return KeySetResult{}, opErr
	}
	if replace {
		if _, err := conn.do("DEL", request.Key); err != nil {
			return KeySetResult{}, upstreamError(err, "DEL 失败")
		}
	}
	reply, err := conn.do(args...)
	if err != nil {
		return KeySetResult{}, upstreamError(err, strings.ToUpper(args[0])+" 失败")
	}
	written := int64(1)
	if keyType == "string" {
		if text, ok := asString(reply); !ok || text != "OK" {
			return KeySetResult{}, opErrorf(pluginapi.E_UPSTREAM, "SET 返回非 OK: %v", reply)
		}
	} else {
		count, ok := asInt(reply)
		if !ok {
			return KeySetResult{}, opErrorf(pluginapi.E_UPSTREAM, "%s 返回非整数", strings.ToUpper(args[0]))
		}
		written = count
		if request.TTLs > 0 {
			expireReply, err := conn.do("EXPIRE", request.Key, strconv.FormatInt(request.TTLs, 10))
			if err != nil {
				return KeySetResult{}, upstreamError(err, "EXPIRE 失败")
			}
			if value, ok := asInt(expireReply); !ok || value != 1 {
				return KeySetResult{}, opErrorf(pluginapi.E_UPSTREAM, "EXPIRE 未生效（键可能在写入后立即过期）")
			}
		}
	}
	ttl, err := readTTL(conn, request.Key)
	if err != nil {
		return KeySetResult{}, err
	}
	return KeySetResult{Key: request.Key, Type: keyType, Written: written, TTLs: ttl, Replace: replace}, nil
}

// KeyDelete 在指定库批量删除（一条 DEL，与 redis.delete 同语义）。
func (c *Client) KeyDelete(instance InstanceConfig, keys []string) (KeyDeleteResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return KeyDeleteResult{}, err
	}
	defer func() { _ = conn.Close() }()

	args := make([]string, 0, len(keys)+1)
	args = append(args, "DEL")
	args = append(args, keys...)
	reply, err := conn.do(args...)
	if err != nil {
		return KeyDeleteResult{}, upstreamError(err, "DEL 失败")
	}
	deleted, ok := asInt(reply)
	if !ok {
		return KeyDeleteResult{}, opErrorf(pluginapi.E_UPSTREAM, "DEL 返回非整数")
	}
	return KeyDeleteResult{DB: instance.DB, Deleted: deleted, Keys: keys}, nil
}

// KeyTTL 在指定库设置或清除 TTL：seconds>0 走 EXPIRE，seconds=-1 走 PERSIST。
func (c *Client) KeyTTL(instance InstanceConfig, key string, seconds int64) (KeyTTLResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return KeyTTLResult{}, err
	}
	defer func() { _ = conn.Close() }()

	if seconds == -1 {
		reply, err := conn.do("PERSIST", key)
		if err != nil {
			return KeyTTLResult{}, upstreamError(err, "PERSIST 失败")
		}
		cleared, ok := asInt(reply)
		if !ok {
			return KeyTTLResult{}, opErrorf(pluginapi.E_UPSTREAM, "PERSIST 返回非整数")
		}
		if cleared == 0 {
			// PERSIST 返回 0 表示键不存在或本来没有 TTL：要区分，先 TYPE。
			typeReply, err := conn.do("TYPE", key)
			if err != nil {
				return KeyTTLResult{}, upstreamError(err, "TYPE 失败")
			}
			if keyType, _ := asString(typeReply); keyType == "none" {
				return KeyTTLResult{}, opErrorf(pluginapi.E_NOTFOUND, "key 不存在: %s", key)
			}
		}
		ttl, err := readTTL(conn, key)
		if err != nil {
			return KeyTTLResult{}, err
		}
		return KeyTTLResult{Key: key, TTLs: ttl, Cleared: cleared == 1}, nil
	}

	reply, err := conn.do("EXPIRE", key, strconv.FormatInt(seconds, 10))
	if err != nil {
		return KeyTTLResult{}, upstreamError(err, "EXPIRE 失败")
	}
	applied, ok := asInt(reply)
	if !ok {
		return KeyTTLResult{}, opErrorf(pluginapi.E_UPSTREAM, "EXPIRE 返回非整数")
	}
	if applied != 1 {
		return KeyTTLResult{}, opErrorf(pluginapi.E_NOTFOUND, "key 不存在: %s", key)
	}
	ttl, err := readTTL(conn, key)
	if err != nil {
		return KeyTTLResult{}, err
	}
	return KeyTTLResult{Key: key, TTLs: ttl, Cleared: false}, nil
}

// KeyRename 在指定库重命名：nx=true 走 RENAMENX（目标存在则不覆盖）。
func (c *Client) KeyRename(instance InstanceConfig, key, newKey string, nx bool) (KeyRenameResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return KeyRenameResult{}, err
	}
	defer func() { _ = conn.Close() }()

	result := KeyRenameResult{Key: key, NewKey: newKey, NX: nx}
	if nx {
		reply, err := conn.do("RENAMENX", key, newKey)
		if err != nil {
			return KeyRenameResult{}, upstreamError(err, "RENAMENX 失败")
		}
		moved, ok := asInt(reply)
		if !ok {
			return KeyRenameResult{}, opErrorf(pluginapi.E_UPSTREAM, "RENAMENX 返回非整数")
		}
		if moved == 1 {
			result.Renamed = true
			return result, nil
		}
		// RENAMENX 返回 0：要么源键不存在，要么目标已存在——用 EXISTS 区分，提示要准确。
		exists, err := keyExists(conn, key)
		if err != nil {
			return KeyRenameResult{}, err
		}
		if !exists {
			return KeyRenameResult{}, opErrorf(pluginapi.E_NOTFOUND, "key 不存在: %s", key)
		}
		result.TargetExisted = true
		result.Hint = "目标键已存在，未覆盖：如需覆盖请传 nx:false 且 confirm:true"
		return result, nil
	}
	reply, err := conn.do("RENAME", key, newKey)
	if err != nil {
		return KeyRenameResult{}, upstreamError(err, "RENAME 失败")
	}
	if text, ok := asString(reply); !ok || text != "OK" {
		return KeyRenameResult{}, opErrorf(pluginapi.E_UPSTREAM, "RENAME 返回非 OK: %v", reply)
	}
	result.Renamed = true
	return result, nil
}

// keyExists 判断键是否存在（EXISTS 返回 0/1）。
func keyExists(conn *respConn, key string) (bool, error) {
	reply, err := conn.do("EXISTS", key)
	if err != nil {
		return false, upstreamError(err, "EXISTS 失败")
	}
	count, ok := asInt(reply)
	if !ok {
		return false, opErrorf(pluginapi.E_UPSTREAM, "EXISTS 返回非整数")
	}
	return count == 1, nil
}

// DBFlush 清空当前连接所在的逻辑库，只发 FLUSHDB ASYNC（异步释放键空间，不阻塞主线程）。
func (c *Client) DBFlush(instance InstanceConfig) (DBFlushResult, error) {
	conn, err := c.dial(instance)
	if err != nil {
		return DBFlushResult{}, err
	}
	defer func() { _ = conn.Close() }()

	reply, err := conn.do("FLUSHDB", "ASYNC")
	if err != nil {
		return DBFlushResult{}, upstreamError(err, "FLUSHDB 失败")
	}
	if text, ok := asString(reply); !ok || text != "OK" {
		return DBFlushResult{}, opErrorf(pluginapi.E_UPSTREAM, "FLUSHDB 返回非 OK: %v", reply)
	}
	return DBFlushResult{
		DB:      instance.DB,
		Flushed: true,
		Async:   true,
		Message: fmt.Sprintf("已异步清空 db%d（FLUSHDB ASYNC）：键空间在后台释放，随后 DBSIZE 归零", instance.DB),
	}, nil
}
