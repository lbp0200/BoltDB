package integration

import (
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestACLIsolatedUserAuthAndPermissions(t *testing.T) {
	t.Parallel()
	srv := StartIsolatedServer(t)
	ctx := t.Context()

	if err := srv.Client.Do(
		ctx, "ACL", "SETUSER", "app", "on", ">pw", "~app:*", "+get", "+set",
	).Err(); err != nil {
		t.Fatalf("ACL SETUSER: %v", err)
	}
	app := redis.NewClient(&redis.Options{
		Addr:     srv.Addr,
		Username: "app",
		Password: "pw",
	})
	defer app.Close()

	if err := app.Set(ctx, "app:1", "v", 0).Err(); err != nil {
		t.Fatalf("app SET app:1: %v", err)
	}
	if got, err := app.Get(ctx, "app:1").Result(); err != nil || got != "v" {
		t.Fatalf("app GET app:1 = %q, %v", got, err)
	}
	if err := app.Get(ctx, "other").Err(); err == nil || !strings.Contains(err.Error(), "NOPERM") {
		t.Fatalf("app GET other = %v, want NOPERM", err)
	}
	if err := app.Del(ctx, "app:1").Err(); err == nil ||
		!strings.Contains(err.Error(), "no permissions to run the 'del' command") {
		t.Fatalf("app DEL = %v, want command NOPERM", err)
	}

	bad := redis.NewClient(&redis.Options{
		Addr:     srv.Addr,
		Username: "app",
		Password: "bad",
	})
	defer bad.Close()
	if err := bad.Ping(ctx).Err(); err == nil || !strings.Contains(err.Error(), "WRONGPASS") {
		t.Fatalf("bad auth = %v, want WRONGPASS", err)
	}
}
