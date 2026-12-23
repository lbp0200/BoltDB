package acl

import "errors"

// ACL 资源上限：约束 ACL SETUSER / aclfile / 配置加载的放大，防止单连接或单文件
// 耗尽内存（DoS 硬化）。数值在 docs/plans/acl-design.md §9.1 与 compatibility.md 声明。
// 正常用法远低于这些上限；超限返回明确错误而非静默截断。
const (
	// MaxUsers 是注册表可容纳的用户总数（含 default）。
	MaxUsers = 1024
	// MaxUserNameLen 是用户名字节上限。
	MaxUserNameLen = 256
	// MaxRulesPerCall 是单次 ACL SETUSER 的规则 token 上限（高于各 per-ruleset 上限，
	// 使后者可在单次调用内被独立触达；跨调用累计仍受 per-ruleset 上限约束）。
	MaxRulesPerCall = 16384
	// MaxSelectors 是单用户 selector 数量上限。
	MaxSelectors = 256
	// MaxKeyPatterns 是单规则集 key 模式数量上限。
	MaxKeyPatterns = 4096
	// MaxChannels 是单规则集 channel 模式数量上限。
	MaxChannels = 4096
	// MaxPatternLen 是单个 key/channel 模式字节上限。
	MaxPatternLen = 512
	// MaxPasswords 是单用户口令哈希数量上限。
	MaxPasswords = 64
	// MaxCommandRules 是单规则集命令规则展示条目上限（约束 +cmd/-cmd 重复追加）。
	MaxCommandRules = 8192
	// MaxACLFileBytes 是 aclfile 读取字节上限（10 MiB）。
	MaxACLFileBytes = 10 << 20
)

// ErrTooManyUsers 表示用户总数达到上限。
var ErrTooManyUsers = errors.New("maximum number of ACL users (1024) reached")

// checkUserName 校验用户名长度（空/空白由调用方另行校验）。
func checkUserName(name string) error {
	if len(name) > MaxUserNameLen {
		return &RuleError{Rule: name, Message: "Username too long"}
	}
	return nil
}

// checkRuleCount 校验单次 SETUSER 规则数量。
func checkRuleCount(n int) error {
	if n > MaxRulesPerCall {
		return &RuleError{Rule: "SETUSER", Message: "Too many rules"}
	}
	return nil
}

// checkPatternLen 校验单个模式长度。
func checkPatternLen(rule, pattern string) error {
	if len(pattern) > MaxPatternLen {
		return ruleErr(rule, "Pattern too long")
	}
	return nil
}
