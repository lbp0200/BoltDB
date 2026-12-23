package acl

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// ErrNoACLFile 表示未配置 aclfile。
var ErrNoACLFile = errors.New("acl file not configured")

// Options 是注册表初始化参数。
type Options struct {
	ACLFile         string
	InlineUsers     []string
	InitialPassword string
}

// Snapshot 是不可变 ACL 状态快照。
type Snapshot struct {
	Users      map[string]*User
	Generation uint64
}

// Registry 管理 ACL 用户表、持久化与 ACL LOG。
type Registry struct {
	mu      sync.Mutex
	snap    atomic.Pointer[Snapshot]
	catalog Catalog
	aclfile string
	log     *Log
}

// NewRegistry 构造 ACL 注册表；默认内置 default 用户为
// on nopass sanitize-payload ~* &* +@all。
func NewRegistry(catalog Catalog, opts Options) (*Registry, error) {
	if catalog == nil {
		return nil, errors.New("acl: nil catalog")
	}
	r := &Registry{catalog: catalog, aclfile: opts.ACLFile, log: NewLog()}
	users := map[string]*User{"default": r.newDefaultUser()}
	r.snap.Store(&Snapshot{Users: users})

	lines := opts.InlineUsers
	if opts.ACLFile != "" {
		data, err := readACLFileBounded(opts.ACLFile)
		if err != nil {
			return nil, fmt.Errorf("acl file %s: %w", opts.ACLFile, err)
		}
		fileLines := make([]string, 0)
		for line := range strings.SplitSeq(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			fileLines = append(fileLines, line)
		}
		lines = append(fileLines, lines...)
	}
	if len(lines) > 0 {
		loaded, err := r.parseUserLines(lines)
		if err != nil {
			return nil, err
		}
		// 启动加载是在内置 default 基础上增量应用；文件/配置未声明 default
		// 时保留内置 default（与 Redis 实测一致）。
		for name, u := range loaded {
			if name == "default" {
				users[name] = u
				continue
			}
			users[name] = u
		}
		r.snap.Store(&Snapshot{Users: users})
	}
	if opts.InitialPassword != "" {
		if err := r.setDefaultPasswordLocked(opts.InitialPassword, true); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (r *Registry) newDefaultUser() *User {
	all := r.catalog.AllCommands()
	allowed := make(map[string]struct{}, len(all))
	for _, leaf := range all {
		allowed[leaf] = struct{}{}
	}
	root := &RuleSet{
		allowed:   allowed,
		firstArgs: map[string]map[string]struct{}{},
		commands:  []string{"+@all"},
		keys:      []KeyPattern{{Pattern: "*", Read: true, Write: true}},
		channels:  []string{"*"},
		allLeaves: len(all),
	}
	return &User{
		Name:            "default",
		Enabled:         true,
		NoPass:          true,
		SanitizePayload: true,
		Root:            root,
	}
}

func (r *Registry) parseUserLines(lines []string) (map[string]*User, error) {
	users := map[string]*User{}
	for i, line := range lines {
		if err := r.ParseUserLine(users, line); err != nil {
			return nil, fmt.Errorf("acl user line %d: %w", i+1, err)
		}
	}
	return users, nil
}

// Catalog 返回命令目录。
func (r *Registry) Catalog() Catalog { return r.catalog }

// ACLFile 返回配置的 aclfile 路径。
func (r *Registry) ACLFile() string { return r.aclfile }

// Log 返回 ACL LOG 实例。
func (r *Registry) Log() *Log { return r.log }

// Generation 返回当前 ACL 状态版本（用户/规则变更会递增）。
func (r *Registry) Generation() uint64 {
	if s := r.snap.Load(); s != nil {
		return s.Generation
	}
	return 0
}

// GetUser 返回用户的不可变快照；不存在返回 nil。
func (r *Registry) GetUser(name string) *User {
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	return snap.Users[name]
}

// UserLines 返回按用户名排序的 canonical `user ...` 行（ACL SAVE/CONFIG REWRITE 共用）。
func (r *Registry) UserLines() []string {
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	names := make([]string, 0, len(snap.Users))
	for name := range snap.Users {
		names = append(names, name)
	}
	sort.Strings(names)
	lines := make([]string, 0, len(names))
	for _, name := range names {
		lines = append(lines, snap.Users[name].ListLine())
	}
	return lines
}

// ValidateUserLines 校验一组 canonical `user ...` 行能否被 ACL 解析。
func ValidateUserLines(cat Catalog, lines []string) error {
	r := &Registry{catalog: cat}
	_, err := r.parseUserLines(lines)
	return err
}

// Users 返回按用户名排序的用户快照。
func (r *Registry) Users() []*User {
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	names := make([]string, 0, len(snap.Users))
	for name := range snap.Users {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]*User, 0, len(names))
	for _, name := range names {
		out = append(out, snap.Users[name])
	}
	return out
}

// AutoLoginUser 返回新连接可自动登录的用户名（默认用户 on && nopass）。
func (r *Registry) AutoLoginUser() string {
	u := r.GetUser("default")
	if u != nil && u.Enabled && u.NoPass {
		return "default"
	}
	return ""
}

// AuthOutcome 是认证结果。
type AuthOutcome struct {
	OK          bool
	UserExists  bool
	Enabled     bool
	NoPass      bool
	DefaultUser bool
}

// Authenticate 校验用户名/口令。
func (r *Registry) Authenticate(name, password string) AuthOutcome {
	u := r.GetUser(name)
	if u == nil {
		return AuthOutcome{UserExists: false, DefaultUser: name == "default"}
	}
	out := AuthOutcome{UserExists: true, Enabled: u.Enabled, NoPass: u.NoPass, DefaultUser: name == "default"}
	if !u.Enabled {
		return out
	}
	if u.NoPass || u.VerifyPassword(password) {
		out.OK = true
	}
	return out
}

// SetUser 创建或增量修改用户；规则解析失败时用户表保持不变。
func (r *Registry) SetUser(name string, rules []string) error {
	if name == "" || strings.ContainsAny(name, " \t\r\n") {
		return &RuleError{Rule: name, Message: "Invalid username"}
	}
	if err := checkUserName(name); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	snap := r.snap.Load()
	users := cloneUsers(snap.Users)
	var u *User
	if existing := users[name]; existing != nil {
		u = existing.clone()
	} else {
		if len(users) >= MaxUsers {
			return ErrTooManyUsers
		}
		u = newUser(name)
	}
	if err := r.applyRules(u, rules); err != nil {
		return err
	}
	users[name] = u
	r.snap.Store(&Snapshot{Users: users, Generation: snap.Generation + 1})
	return nil
}

// DeleteUsers 删除用户（保留 default），返回实际删除的用户名。
func (r *Registry) DeleteUsers(names []string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	snap := r.snap.Load()
	users := cloneUsers(snap.Users)
	deleted := make([]string, 0, len(names))
	for _, name := range names {
		if name == "default" {
			continue
		}
		if _, ok := users[name]; !ok {
			continue
		}
		delete(users, name)
		deleted = append(deleted, name)
	}
	if len(deleted) > 0 {
		r.snap.Store(&Snapshot{Users: users, Generation: snap.Generation + 1})
	}
	return deleted
}

// Evaluation 评估请求；调用方持有不可变 User 快照。
func (r *Registry) Evaluate(user *User, req Request) Decision {
	if user == nil {
		return Decision{Allowed: false, Reason: "command", Object: req.Leaf}
	}
	return user.Evaluate(req)
}

// IsUnrestricted 报告用户是否处于默认全放行 fast path。
func (r *Registry) IsUnrestricted(user *User) bool {
	return user != nil && user.Unrestricted()
}

// SetDefaultPassword 兼容 BOLTDB_PASSWORD / SetAuthPassword：覆盖 default 口令。
func (r *Registry) SetDefaultPassword(pw string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.setDefaultPasswordLocked(pw, false)
}

func (r *Registry) setDefaultPasswordLocked(pw string, onlyIfNopass bool) error {
	snap := r.snap.Load()
	users := cloneUsers(snap.Users)
	u := users["default"]
	if u == nil {
		u = r.newDefaultUser()
	} else {
		u = u.clone()
	}
	if onlyIfNopass && !u.NoPass {
		return nil
	}
	u.Enabled = true
	u.passwordHashes = nil
	if pw == "" {
		u.NoPass = true
	} else {
		u.NoPass = false
		u.passwordHashes = append(u.passwordHashes, sha256.Sum256([]byte(pw)))
	}
	users["default"] = u
	r.snap.Store(&Snapshot{Users: users, Generation: snap.Generation + 1})
	return nil
}

func cloneUsers(users map[string]*User) map[string]*User {
	out := make(map[string]*User, len(users))
	maps.Copy(out, users)
	return out
}

// readACLFileBounded 读取 aclfile，超过 MaxACLFileBytes 拒绝（防大文件放大）。
func readACLFileBounded(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Size() > MaxACLFileBytes {
		return nil, fmt.Errorf("acl file too large (%d bytes > %d)", info.Size(), MaxACLFileBytes)
	}
	return os.ReadFile(path)
}

// Save 将当前用户表原子写入 aclfile。
func (r *Registry) Save() error {
	if r.aclfile == "" {
		return ErrNoACLFile
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	lines := r.UserLines()
	content := strings.Join(lines, "\n") + "\n"
	dir := filepath.Dir(r.aclfile)
	tmp, err := os.CreateTemp(dir, ".boltdb-acl-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.WriteString(content); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, r.aclfile); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// Load 从 aclfile 重新加载用户表；任何解析失败保持旧状态。
func (r *Registry) Load() error {
	if r.aclfile == "" {
		return ErrNoACLFile
	}
	data, err := readACLFileBounded(r.aclfile)
	if err != nil {
		return err
	}
	lines := make([]string, 0)
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		lines = append(lines, line)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	parsed, err := r.parseUserLines(lines)
	if err != nil {
		return err
	}
	users := map[string]*User{"default": r.newDefaultUser()}
	maps.Copy(users, parsed)
	snap := r.snap.Load()
	r.snap.Store(&Snapshot{Users: users, Generation: snap.Generation + 1})
	return nil
}
