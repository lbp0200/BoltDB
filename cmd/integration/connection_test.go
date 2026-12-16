package integration

import (
	"testing"

	"github.com/zeebo/assert"
)

// TestConnection 测试连接命令。使用隔离服务器验证最基础的 PING/ECHO 契约，
// 避免该示例测试依赖共享服务器的 ClearAllData/ClearCaches 清理语义。
func TestConnection(t *testing.T) {
	srv := StartIsolatedServer(t)
	client := srv.Client

	ctx := t.Context()

	// PING
	pong, err := client.Ping(ctx).Result()
	assert.NoError(t, err)
	assert.Equal(t, "PONG", pong)

	// ECHO
	echo, err := client.Echo(ctx, "Hello").Result()
	assert.NoError(t, err)
	assert.Equal(t, "Hello", echo)
}
