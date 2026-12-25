package integration

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// TestRole 测试 ROLE 命令
func TestRole(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// ROLE - 获取角色（单机模式下是master）
	result, err := sharedClient.Do(ctx, "ROLE").Result()
	assert.NoError(t, err)

	arr, ok := result.([]any)
	assert.True(t, ok)
	assert.Equal(t, 3, len(arr))
	assert.Equal(t, "master", arr[0])
}

// TestConfigGet 测试 CONFIG GET 命令（RESP3 返回 Map）
func TestConfigGet(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()
	// 共享连接可能被 HELLO(无参) 降级到 RESP2，恢复 RESP3 保证 Map 响应形态。
	defer func() { _ = sharedClient.Do(ctx, "HELLO", "3").Err() }()
	_, _ = sharedClient.Do(ctx, "HELLO", "3").Result()

	// CONFIG GET - 获取所有配置（RESP3: Map）
	result, err := sharedClient.Do(
		ctx,
		"CONFIG",
		"GET",
		"*",
	).Result()
	assert.NoError(t, err)

	m, ok := result.(map[any]any)
	assert.True(t, ok)
	assert.True(t, len(m) >= 2)

	// CONFIG GET - 获取特定配置（RESP3: Map with one entry）
	result, err = sharedClient.Do(
		ctx,
		"CONFIG",
		"GET",
		"maxmemory",
	).Result()
	assert.NoError(t, err)

	m, ok = result.(map[any]any)
	assert.True(t, ok)
	assert.Equal(t, 1, len(m))
	v, has := m["maxmemory"]
	assert.True(t, has)
	// C2.1：maxmemory 生效值以 Redis 规范化字节数字符串返回（未设置 = "0"）。
	assert.Equal(t, "0", v)
}

// TestConfigSet 测试 CONFIG SET 命令
func TestConfigSet(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CONFIG SET - 设置已知可写配置（slowlog-max-len 为白名单参数）
	result, err := sharedClient.Do(
		ctx,
		"CONFIG",
		"SET",
		"slowlog-max-len",
		"200",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// CONFIG SET - 已知 no-op 配置（save 等）也应返回 OK
	result, err = sharedClient.Do(
		ctx,
		"CONFIG",
		"SET",
		"save",
		"",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// CONFIG REWRITE：BoltDB 无配置文件启动，与 Redis 一致报错。
	_, err = sharedClient.Do(ctx, "CONFIG", "REWRITE").Result()
	assert.True(t, err != nil)
	assert.True(t, strings.Contains(err.Error(), "without a config file"))
}

// TestClientList 测试 CLIENT LIST 命令
func TestClientList(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT LIST - 获取客户端列表
	result, err := sharedClient.Do(ctx, "CLIENT", "LIST").Result()
	assert.NoError(t, err)

	list, ok := result.(string)
	assert.True(t, ok)
	assert.True(t, len(list) > 0)
}

// TestClientGetName 测试 CLIENT GETNAME 命令
// 注意：使用共享连接，初始 client name 可能被其他测试设置（如 TestCommandCompleteness_Connection）。
// 因此只测试 SETNAME → GETNAME 的完整往返，不假定初始状态。
func TestClientGetName(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT SETNAME - 设置客户端名称
	result, err := sharedClient.Do(
		ctx,
		"CLIENT",
		"SETNAME",
		"test-client",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// CLIENT GETNAME - 验证名称
	result, err = sharedClient.Do(ctx, "CLIENT", "GETNAME").Result()
	assert.NoError(t, err)
	assert.Equal(t, "test-client", result)
}

// TestClientSetName 测试 CLIENT SETNAME 命令
func TestClientSetName(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT SETNAME - 设置客户端名称
	result, err := sharedClient.Do(
		ctx,
		"CLIENT",
		"SETNAME",
		"myclient",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// 验证
	name, _ := sharedClient.Do(ctx, "CLIENT", "GETNAME").Result()
	assert.Equal(t, "myclient", name)
}

// TestClientPause 测试 CLIENT PAUSE 命令
func TestClientPause(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT PAUSE - 暂停客户端
	result, err := sharedClient.Do(
		ctx,
		"CLIENT",
		"PAUSE",
		"1000",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// CLIENT UNPAUSE - 恢复客户端
	result, err = sharedClient.Do(ctx, "CLIENT", "UNPAUSE").Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)
}

// TestBgSave 测试 BGSAVE 命令
func TestBgSave(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// BGSAVE - 后台保存
	result, err := sharedClient.Do(ctx, "BGSAVE").Result()
	assert.NoError(t, err)
	assert.Equal(t, "Background saving started", result)
}

// TestLastSave 测试 LASTSAVE 命令
func TestLastSave(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// 先执行 BGSAVE 来设置 lastSaveTime
	_, err := sharedClient.Do(ctx, "BGSAVE").Result()
	assert.NoError(t, err)
	time.Sleep(100 * time.Millisecond) // 等待后台保存完成

	// LASTSAVE - 获取最后保存时间
	result, err := sharedClient.Do(ctx, "LASTSAVE").Result()
	assert.NoError(t, err)

	timestamp, ok := result.(int64)
	assert.True(t, ok)
	// 应该是一个有效的时间戳
	assert.True(t, timestamp > 0)
}

// TestShutdown sends SHUTDOWN NOSAVE to a live BoltDB server. The shared
// TestMain handler has no OnShutdown hook and must stay up for later tests,
// so this probe uses a private listener. The command replies +OK then the
// hook closes the listener (same shape as production: OK, then ServeTCP
// returns). A client error from the subsequent drop is acceptable; asserting
// that an error *must* occur was wrong — the reply is OK.
func TestShutdown(t *testing.T) {
	srv := StartIsolatedServer(t)

	hook := make(chan struct{})
	srv.Handler.OnShutdown = func() {
		select {
		case <-hook:
		default:
			close(hook)
		}
		_ = srv.listener.Close()
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	result, err := srv.Client.Do(ctx, "SHUTDOWN", "NOSAVE").Result()
	if err != nil {
		t.Logf("SHUTDOWN NOSAVE: client error after close (ok): %v", err)
	} else if s, ok := result.(string); !ok || s != "OK" {
		t.Fatalf("SHUTDOWN NOSAVE: got %v (%T), want OK", result, result)
	}

	select {
	case <-hook:
	case <-time.After(2 * time.Second):
		t.Fatal("SHUTDOWN did not invoke OnShutdown")
	}

	dialer := net.Dialer{Timeout: 500 * time.Millisecond}
	conn, derr := dialer.DialContext(ctx, "tcp", srv.Addr)
	if derr == nil {
		_ = conn.Close()
		t.Fatal("listener still accepting after SHUTDOWN")
	}
}

// TestClientKill 测试 CLIENT KILL 命令
func TestClientKill(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT KILL - 杀死客户端连接（格式: ip:port）
	_, err := sharedClient.Do(
		ctx,
		"CLIENT",
		"KILL",
		"127.0.0.1:12345",
	).Result()
	// 无匹配连接时 Redis 返回 "No such client" 错误。
	assert.True(t, err != nil)
	assert.True(t, strings.Contains(err.Error(), "No such client"))
}

// TestClientID 测试 CLIENT ID 命令
func TestClientID(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT ID - 获取客户端ID
	result, err := sharedClient.Do(ctx, "CLIENT", "ID").Result()
	assert.NoError(t, err)

	id, ok := result.(int64)
	assert.True(t, ok)
	assert.True(t, id >= 1) // CLIENT ID is always >= 1
}

// TestClientInfo 测试 CLIENT INFO 命令
func TestClientInfo(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT INFO - 获取客户端信息
	result, err := sharedClient.Do(ctx, "CLIENT", "INFO").Result()
	assert.NoError(t, err)

	info, ok := result.(string)
	assert.True(t, ok)
	assert.True(t, len(info) > 0)
}

// TestClientNoEvict 测试 CLIENT NOEVICT 命令
func TestClientNoEvict(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT NOEVICT - 设置内存驱逐策略
	result, err := sharedClient.Do(
		ctx,
		"CLIENT",
		"NO-EVICT",
		"ON",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	result, err = sharedClient.Do(
		ctx,
		"CLIENT",
		"NO-EVICT",
		"OFF",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)
}

// TestClientTracking 测试 CLIENT TRACKING 命令
func TestClientTracking(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// CLIENT TRACKING - 启用跟踪
	result, err := sharedClient.Do(
		ctx,
		"CLIENT",
		"TRACKING",
		"ON",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)

	// CLIENT TRACKING - 禁用跟踪
	result, err = sharedClient.Do(
		ctx,
		"CLIENT",
		"TRACKING",
		"OFF",
	).Result()
	assert.NoError(t, err)
	assert.Equal(t, "OK", result)
}

// TestModuleList 测试 MODULE LIST 命令
func TestModuleList(t *testing.T) {
	setupTest(t)
	defer teardownTest(t)

	ctx := t.Context()

	// MODULE LIST - 列出加载的模块
	result, err := sharedClient.Do(ctx, "MODULE", "LIST").Result()
	assert.NoError(t, err)

	arr, ok := result.([]any)
	assert.True(t, ok)
	// 没有加载模块时返回空数组
	assert.Equal(t, 0, len(arr))
}
