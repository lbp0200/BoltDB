package server

import (
	"strconv"
	"strings"
)

// C3：save 自动 BGSAVE。默认规则与 Redis 8.2.1 一致：
// "3600 1 300 100 60 10000"（1 小时/1 次变更、5 分钟/100 次、1 分钟/10000 次）。
const defaultSaveRulesValue = "3600 1 300 100 60 10000"

const (
	saveConfigErrPrefix    = "ERR CONFIG SET failed (possibly related to argument 'save') - "
	saveConfigErrInvalid   = saveConfigErrPrefix + "Invalid save parameters"
	appendOnlyConfigPrefix = "ERR CONFIG SET failed (possibly related to argument 'appendonly') - "
	appendOnlyConfigErr    = appendOnlyConfigPrefix + "argument must be 'yes' or 'no'"
	appendOnlyUnsupported  = appendOnlyConfigPrefix +
		"appendonly yes is not supported: AOF is not implemented (use save/BGSAVE for RDB snapshots)"
)

// saveRule 是一条自动保存规则：距上次保存超过 Seconds 秒且 dirty >= Changes。
type saveRule struct {
	Seconds int64
	Changes int64
}

// parseSaveRulesValue 解析并规范化 save 配置值（对齐 Redis 8.2.1 setConfigSaveOption）：
//   - 空串 "" 表示禁用自动保存（零条规则）；
//   - 其余按字面单个空格拆分（连续/首尾空格产生空 token → 非法）；
//   - 成对出现：seconds >= 1，changes >= 0；每对解析为十进制整数；
//   - 规范化为 "<seconds> <changes> ..."。
func parseSaveRulesValue(s string) (canonical string, rules []saveRule, ok bool) {
	if s == "" {
		return "", nil, true
	}
	tokens := strings.Split(s, " ")
	if len(tokens)%2 != 0 {
		return "", nil, false
	}
	rules = make([]saveRule, 0, len(tokens)/2)
	parts := make([]string, 0, len(tokens))
	for i := 0; i < len(tokens); i += 2 {
		seconds, err := strconv.ParseInt(tokens[i], 10, 64)
		if err != nil || seconds < 1 {
			return "", nil, false
		}
		changes, err := strconv.ParseInt(tokens[i+1], 10, 64)
		if err != nil || changes < 0 {
			return "", nil, false
		}
		rules = append(rules, saveRule{Seconds: seconds, Changes: changes})
		parts = append(parts, strconv.FormatInt(seconds, 10), strconv.FormatInt(changes, 10))
	}
	return strings.Join(parts, " "), rules, true
}

// canonicalAppendOnlyValue 校验 appendonly 取值（yes/no）。BoltDB 未实现 AOF，
// 调用方对 yes 必须明确拒绝/回退，不得静默伪装。
func canonicalAppendOnlyValue(s string) (string, bool) {
	lower := strings.ToLower(s)
	if lower != "yes" && lower != "no" {
		return "", false
	}
	return lower, true
}
