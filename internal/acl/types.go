package acl

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"slices"
	"strings"
)

// Catalog 提供命令与 ACL 类别元数据，由 server 侧唯一命令目录实现。
type Catalog interface {
	CommandExists(leaf string) bool
	ExpandCommand(name string) []string
	Categories() []string
	CategoryExists(category string) bool
	CategoryCommands(category string) []string
	AllCommands() []string
}

// KeyPattern 是一个 key 权限模式；~ 为读写，%R~ 为只读，%W~ 为只写。
type KeyPattern struct {
	Pattern string
	Read    bool
	Write   bool
}

// KeyRequirement 描述一条命令对某个 key 的访问需求。
type KeyRequirement struct {
	Key       string
	NeedRead  bool
	NeedWrite bool
	Any       bool
}

// ChannelRequirement 描述 channel 访问需求；Pattern=true 表示 PSUBSCRIBE 字面匹配。
type ChannelRequirement struct {
	Name    string
	Pattern bool
}

// Request 是待鉴权的命令请求摘要。
type Request struct {
	Leaf     string
	FirstArg string
	Keys     []KeyRequirement
	Channels []ChannelRequirement
}

// Decision 是 ACL 评估结果。
type Decision struct {
	Allowed bool
	Reason  string
	Object  string
}

// RuleSet 是单个规则集（root 或 selector）的编译结果。
type RuleSet struct {
	allowed   map[string]struct{}
	firstArgs map[string]map[string]struct{}
	commands  []string // 规范化展示规则（如 "-@all +get"）
	keys      []KeyPattern
	channels  []string
	allLeaves int
}

func newRuleSet(initialDesc string) *RuleSet {
	rs := &RuleSet{allowed: map[string]struct{}{}, firstArgs: map[string]map[string]struct{}{}}
	if initialDesc != "" {
		rs.commands = append(rs.commands, initialDesc)
	}
	return rs
}

func (rs *RuleSet) clone() *RuleSet {
	out := &RuleSet{
		allowed:   make(map[string]struct{}, len(rs.allowed)),
		firstArgs: make(map[string]map[string]struct{}, len(rs.firstArgs)),
		commands:  append([]string(nil), rs.commands...),
		keys:      append([]KeyPattern(nil), rs.keys...),
		channels:  append([]string(nil), rs.channels...),
		allLeaves: rs.allLeaves,
	}
	for k := range rs.allowed {
		out.allowed[k] = struct{}{}
	}
	for k, vals := range rs.firstArgs {
		m := make(map[string]struct{}, len(vals))
		for v := range vals {
			m[v] = struct{}{}
		}
		out.firstArgs[k] = m
	}
	return out
}

func (rs *RuleSet) allowsLeaf(leaf string, firstArg string) bool {
	if _, ok := rs.allowed[leaf]; ok {
		return true
	}
	if firstArg != "" {
		if args, ok := rs.firstArgs[leaf]; ok {
			if _, ok := args[firstArg]; ok {
				return true
			}
		}
	}
	return false
}

func (rs *RuleSet) allowsKeys(reqs []KeyRequirement) (bool, string) {
	for _, req := range reqs {
		if !rs.allowsKey(req) {
			return false, req.Key
		}
	}
	return true, ""
}

func (rs *RuleSet) allowsKey(req KeyRequirement) bool {
	for _, p := range rs.keys {
		if !GlobMatch(p.Pattern, req.Key) {
			continue
		}
		if req.Any {
			if p.Read || p.Write {
				return true
			}
			continue
		}
		if (!req.NeedRead || p.Read) && (!req.NeedWrite || p.Write) {
			return true
		}
	}
	return false
}

func (rs *RuleSet) allowsChannels(reqs []ChannelRequirement) (bool, string) {
	for _, req := range reqs {
		if req.Pattern {
			if !containsString(rs.channels, req.Name) {
				return false, req.Name
			}
			continue
		}
		ok := false
		for _, pattern := range rs.channels {
			if GlobMatch(pattern, req.Name) {
				ok = true
				break
			}
		}
		if !ok {
			return false, req.Name
		}
	}
	return true, ""
}

func containsString(list []string, target string) bool {
	return slices.Contains(list, target)
}

// User 是 ACL 用户定义；快照中的 User 不可变，修改走克隆。
type User struct {
	Name            string
	Enabled         bool
	NoPass          bool
	SanitizePayload bool
	passwordHashes  [][sha256.Size]byte
	Root            *RuleSet
	Selectors       []*RuleSet
}

func newUser(name string) *User {
	return &User{
		Name:            name,
		SanitizePayload: true,
		Root:            newRuleSet("-@all"),
	}
}

func (u *User) clone() *User {
	out := &User{
		Name:            u.Name,
		Enabled:         u.Enabled,
		NoPass:          u.NoPass,
		SanitizePayload: u.SanitizePayload,
		passwordHashes:  append([][sha256.Size]byte(nil), u.passwordHashes...),
		Root:            u.Root.clone(),
	}
	out.Selectors = make([]*RuleSet, len(u.Selectors))
	for i, sel := range u.Selectors {
		out.Selectors[i] = sel.clone()
	}
	return out
}

// Flags 返回 GETUSER/LIST 使用的用户 flag 列表（顺序与 Redis 常见输出一致）。
func (u *User) Flags() []string {
	flags := []string{}
	if u.Enabled {
		flags = append(flags, "on")
	} else {
		flags = append(flags, "off")
	}
	if u.NoPass {
		flags = append(flags, "nopass")
	}
	if u.SanitizePayload {
		flags = append(flags, "sanitize-payload")
	}
	return flags
}

// PasswordHexes 返回口令哈希的十六进制串（按插入顺序）。
func (u *User) PasswordHexes() []string {
	out := make([]string, len(u.passwordHashes))
	for i, h := range u.passwordHashes {
		out[i] = hex.EncodeToString(h[:])
	}
	return out
}

// CommandsDescription 返回 root/selector 的 commands 字段。
func (rs *RuleSet) CommandsDescription() string {
	if len(rs.commands) == 0 {
		return "-@all"
	}
	parts := make([]string, len(rs.commands))
	for i, c := range rs.commands {
		parts[i] = aclQuoteIfNeeded(c)
	}
	return strings.Join(parts, " ")
}

// KeysDescription 返回 keys 字段。
func (rs *RuleSet) KeysDescription() string {
	parts := make([]string, 0, len(rs.keys))
	for _, kp := range rs.keys {
		parts = append(parts, keyPatternString(kp))
	}
	return strings.Join(parts, " ")
}

func keyPatternString(kp KeyPattern) string {
	var s string
	switch {
	case kp.Read && kp.Write:
		s = "~" + kp.Pattern
	case kp.Read:
		s = "%R~" + kp.Pattern
	case kp.Write:
		s = "%W~" + kp.Pattern
	default:
		s = "~" + kp.Pattern
	}
	return aclQuoteIfNeeded(s)
}

// aclQuoteIfNeeded 在 token 含空格/制表/换行/引号/反斜杠/括号时用双引号包裹
// 并转义 \ 与 "，保证 ACL LIST/SAVE/CONFIG REWRITE 序列化可被 splitACLLine 无损重解析。
func aclQuoteIfNeeded(s string) string {
	if !strings.ContainsAny(s, " \t\r\n\"\\()") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	// 按字节处理，保留任意二进制模式（非法 UTF-8 字节不被 rune 迭代展开）。
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\\' || c == '"' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	b.WriteByte('"')
	return b.String()
}

// ChannelsDescription 返回 channels 字段。
func (rs *RuleSet) ChannelsDescription() string {
	if len(rs.channels) == 0 {
		return ""
	}
	parts := make([]string, 0, len(rs.channels))
	for _, ch := range rs.channels {
		parts = append(parts, aclQuoteIfNeeded("&"+ch))
	}
	return strings.Join(parts, " ")
}

// RootDescription 返回 root rule set。
func (u *User) RootDescription() string {
	return u.Root.CommandsDescription()
}

// KeysDescription 返回 root keys。
func (u *User) KeysDescription() string {
	return u.Root.KeysDescription()
}

// ChannelsDescription 返回 root channels。
func (u *User) ChannelsDescription() string {
	return u.Root.ChannelsDescription()
}

// SelectorView 是 selector 的只读展示字段。
type SelectorView struct {
	Commands string
	Keys     string
	Channels string
}

// SelectorsView 返回 selector 列表展示字段。
func (u *User) SelectorsView() []SelectorView {
	out := make([]SelectorView, len(u.Selectors))
	for i, sel := range u.Selectors {
		out[i] = SelectorView{
			Commands: sel.CommandsDescription(),
			Keys:     sel.KeysDescription(),
			Channels: sel.ChannelsDescription(),
		}
	}
	return out
}

// ListLine 生成 Redis 风格的 user 行（ACL LIST / ACL SAVE）。
func (u *User) ListLine() string {
	parts := []string{"user", u.Name}
	parts = append(parts, u.Flags()...)
	for _, h := range u.PasswordHexes() {
		parts = append(parts, "#"+h)
	}
	if keys := u.KeysDescription(); keys != "" {
		parts = append(parts, keys)
	}
	if channels := u.ChannelsDescription(); channels != "" {
		parts = append(parts, channels)
	} else {
		parts = append(parts, "resetchannels")
	}
	parts = append(parts, u.Root.CommandsDescription())
	for _, sel := range u.SelectorsView() {
		inner := []string{}
		if sel.Keys != "" {
			inner = append(inner, sel.Keys)
		}
		if sel.Channels != "" {
			inner = append(inner, sel.Channels)
		} else {
			inner = append(inner, "resetchannels")
		}
		inner = append(inner, sel.Commands)
		parts = append(parts, "("+strings.Join(inner, " ")+")")
	}
	return strings.Join(parts, " ")
}

// VerifyPassword 校验用户口令；nopass 对任意口令通过。
func (u *User) VerifyPassword(password string) bool {
	if u.NoPass {
		return true
	}
	sum := sha256.Sum256([]byte(password))
	matched := 0
	for _, h := range u.passwordHashes {
		matched |= subtle.ConstantTimeCompare(h[:], sum[:])
	}
	return matched == 1
}

// Evaluate 评估请求：root 或任一 selector 完整通过即允许。
func (u *User) Evaluate(req Request) Decision {
	if d := evaluateRuleSet(u.Root, req); d.Allowed {
		return d
	} else {
		for _, sel := range u.Selectors {
			if sel == nil {
				continue
			}
			if sd := evaluateRuleSet(sel, req); sd.Allowed {
				return sd
			}
		}
		return d
	}
}

func evaluateRuleSet(rs *RuleSet, req Request) Decision {
	if !rs.allowsLeaf(req.Leaf, req.FirstArg) {
		return Decision{Allowed: false, Reason: "command", Object: req.Leaf}
	}
	if ok, obj := rs.allowsKeys(req.Keys); !ok {
		return Decision{Allowed: false, Reason: "key", Object: obj}
	}
	if ok, obj := rs.allowsChannels(req.Channels); !ok {
		return Decision{Allowed: false, Reason: "channel", Object: obj}
	}
	return Decision{Allowed: true}
}

// AllowsChannel 仅按 channel 规则判断频道是否可访问（不检查命令权限，
// 供 PUBSUB CHANNELS/NUMSUB 自省过滤与订阅复核使用）。
func (u *User) AllowsChannel(name string) bool {
	check := func(rs *RuleSet) bool {
		for _, pattern := range rs.channels {
			if GlobMatch(pattern, name) {
				return true
			}
		}
		return false
	}
	if u.Root != nil && check(u.Root) {
		return true
	}
	for _, sel := range u.Selectors {
		if sel != nil && check(sel) {
			return true
		}
	}
	return false
}

// AllowsPatternLiteral 报告 PSUBSCRIBE 模式（字面匹配语义）是否仍被允许：
// 与授权时 channelRequirements 的 Pattern 分支一致，请求模式必须与允许
// channel 模式字面相等（root 或任一 selector）。
func (u *User) AllowsPatternLiteral(pattern string) bool {
	check := func(rs *RuleSet) bool {
		return containsString(rs.channels, pattern)
	}
	if u.Root != nil && check(u.Root) {
		return true
	}
	for _, sel := range u.Selectors {
		if sel != nil && check(sel) {
			return true
		}
	}
	return false
}

// Unrestricted 报告 root 规则集是否为默认全放行（用于热路径快速跳过提取）。
func (u *User) Unrestricted() bool {
	if len(u.Selectors) > 0 || u.Root == nil {
		return false
	}
	if len(u.Root.allowed) < u.Root.allLeaves || len(u.Root.firstArgs) > 0 {
		return false
	}
	allKeys := false
	for _, kp := range u.Root.keys {
		if kp.Pattern == "*" && kp.Read && kp.Write {
			allKeys = true
			break
		}
	}
	if !allKeys {
		return false
	}
	return slices.Contains(u.Root.channels, "*")
}
