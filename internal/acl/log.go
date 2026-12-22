package acl

import (
	"sync"
	"time"
)

const (
	defaultLogMaxLen = 128
	logAggregateSec  = 60
)

// LogAdd 是写入 ACL LOG 的事件参数。
type LogAdd struct {
	Reason     string
	Context    string
	Object     string
	Username   string
	ClientInfo string
}

// LogEntry 是一条 ACL LOG 记录。
type LogEntry struct {
	Count      int64
	Reason     string
	Context    string
	Object     string
	Username   string
	ClientInfo string
	EntryID    int64
	CreatedMS  int64
	UpdatedMS  int64
}

// Log 是带 60 秒聚合与上限的 ACL 安全事件日志。
type Log struct {
	mu      sync.Mutex
	entries []LogEntry
	nextID  int64
	maxLen  int
	now     func() time.Time
}

// NewLog 创建 ACL LOG 缓冲。
func NewLog() *Log {
	return &Log{maxLen: defaultLogMaxLen, now: time.Now}
}

// Add 记录或聚合一条事件。
func (l *Log) Add(add LogAdd) {
	if l == nil {
		return
	}
	nowMS := l.now().UnixMilli()
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := range l.entries {
		e := &l.entries[i]
		if e.Reason == add.Reason && e.Object == add.Object &&
			e.Username == add.Username && e.Context == add.Context &&
			nowMS-e.UpdatedMS <= logAggregateSec*1000 {
			e.Count++
			e.UpdatedMS = nowMS
			e.ClientInfo = add.ClientInfo
			return
		}
	}
	entry := LogEntry{
		Count:      1,
		Reason:     add.Reason,
		Context:    add.Context,
		Object:     add.Object,
		Username:   add.Username,
		ClientInfo: add.ClientInfo,
		EntryID:    l.nextID,
		CreatedMS:  nowMS,
		UpdatedMS:  nowMS,
	}
	l.nextID++
	l.entries = append([]LogEntry{entry}, l.entries...)
	if len(l.entries) > l.maxLen {
		l.entries = l.entries[:l.maxLen]
	}
}

// List 返回最多 max 条记录（max<=0 返回当前全部；默认上限为 10 由调用方处理）。
func (l *Log) List(max int) []LogEntry {
	if l == nil {
		return []LogEntry{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(l.entries)
	if max > 0 && max < n {
		n = max
	}
	out := make([]LogEntry, n)
	copy(out, l.entries[:n])
	return out
}

// Reset 清空 ACL LOG（保留 entry-id 递增序号）。
func (l *Log) Reset() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.entries = nil
	l.mu.Unlock()
}
