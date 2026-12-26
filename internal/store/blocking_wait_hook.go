package store

import "context"

// BlockingWaitHook 用于在阻塞命令真正进入等待时暂停上层持有的快照读锁，
// 醒来后重新获取。BGSAVE/FULLRESYNC 持 SnapshotMuLock 作写栅栏时，若阻塞
// 命令在整个等待期间持有 SnapshotMuRLock，就会把 SAVE/BGSAVE/全量同步以及
// 排在其后的所有写命令永久卡住（BLPOP key 0 是合法 Redis 用法）。
type BlockingWaitHook func(waiting bool)

type blockingWaitHookKey struct{}

// WithBlockingWaitHook 把阻塞等待钩子挂到 ctx 上，供 store 阻塞命令在
// 进入/离开 select 等待时通知上层。
func WithBlockingWaitHook(ctx context.Context, hook BlockingWaitHook) context.Context {
	if hook == nil {
		return ctx
	}
	return context.WithValue(ctx, blockingWaitHookKey{}, hook)
}

func notifyBlockingWait(ctx context.Context, waiting bool) {
	if ctx == nil {
		return
	}
	hook, _ := ctx.Value(blockingWaitHookKey{}).(BlockingWaitHook)
	if hook != nil {
		hook(waiting)
	}
}
