package acl

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// RuleError 表示 ACL SETUSER 单条规则解析/应用失败。
type RuleError struct {
	Rule    string
	Message string
}

func (e *RuleError) Error() string {
	return fmt.Sprintf("Error in ACL SETUSER modifier '%s': %s", e.Rule, e.Message)
}

func ruleErr(rule, msg string) error {
	return &RuleError{Rule: rule, Message: msg}
}

// ApplyRules 在 root 上按顺序应用 ACL SETUSER 规则。
func (r *Registry) applyRules(u *User, rules []string) error {
	if err := checkRuleCount(len(rules)); err != nil {
		return err
	}
	for i := 0; i < len(rules); i++ {
		rule := rules[i]
		if strings.HasPrefix(rule, "(") && !strings.HasSuffix(rule, ")") {
			var b strings.Builder
			b.WriteString(rule)
			for i+1 < len(rules) {
				i++
				b.WriteByte(' ')
				b.WriteString(rules[i])
				if strings.HasSuffix(rules[i], ")") {
					break
				}
			}
			rule = b.String()
		}
		if strings.HasPrefix(rule, "(") && strings.HasSuffix(rule, ")") {
			if err := r.applySelectorRule(u, rule); err != nil {
				return err
			}
			continue
		}
		if err := r.applyRootRule(u, rule); err != nil {
			return err
		}
	}
	r.normalizeRuleSet(u.Root)
	return nil
}

func (r *Registry) applySelectorRule(u *User, token string) error {
	if len(u.Selectors) >= MaxSelectors {
		return ruleErr(token, "Too many selectors")
	}
	inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(token, "("), ")"))
	fields, err := splitACLLine(inner)
	if err != nil {
		return ruleErr(token, err.Error())
	}
	if len(fields) == 0 {
		return ruleErr(token, "Syntax error")
	}
	sel := newRuleSet("-@all")
	sel.allLeaves = len(r.catalog.AllCommands())
	for _, rule := range fields {
		if err := r.applySelectorField(sel, rule); err != nil {
			return err
		}
	}
	r.normalizeRuleSet(sel)
	u.Selectors = append(u.Selectors, sel)
	return nil
}

func (r *Registry) applySelectorField(sel *RuleSet, rule string) error {
	switch {
	case strings.HasPrefix(rule, "+"), strings.HasPrefix(rule, "-"):
		return r.applyCommandRule(sel, rule)
	case rule == "allcommands":
		return r.applyCommandRule(sel, "+@all")
	case rule == "nocommands":
		return r.applyCommandRule(sel, "-@all")
	case strings.HasPrefix(rule, "~"), strings.HasPrefix(rule, "%"),
		rule == "allkeys", rule == "resetkeys":
		return applyKeyRule(sel, rule)
	case strings.HasPrefix(rule, "&"), rule == "allchannels", rule == "resetchannels":
		return applyChannelRule(sel, rule)
	default:
		return ruleErr(rule, "Syntax error")
	}
}

func (r *Registry) applyRootRule(u *User, rule string) error {
	switch rule {
	case "":
		return ruleErr(rule, "Syntax error")
	case "on":
		u.Enabled = true
		return nil
	case "off":
		u.Enabled = false
		return nil
	case "nopass":
		u.passwordHashes = nil
		u.NoPass = true
		return nil
	case "resetpass":
		u.passwordHashes = nil
		u.NoPass = false
		return nil
	case "sanitize-payload":
		u.SanitizePayload = true
		return nil
	case "skip-sanitize-payload":
		u.SanitizePayload = false
		return nil
	case "reset":
		fresh := newUser(u.Name)
		u.Enabled = false
		u.NoPass = false
		u.SanitizePayload = fresh.SanitizePayload
		u.passwordHashes = nil
		u.Root = fresh.Root
		u.Selectors = nil
		return nil
	case "clearselectors":
		u.Selectors = nil
		return nil
	case "allkeys":
		return applyKeyRule(u.Root, "~*")
	case "resetkeys":
		u.Root.keys = nil
		return nil
	case "allchannels":
		return applyChannelRule(u.Root, "&*")
	case "resetchannels":
		u.Root.channels = nil
		return nil
	case "allcommands":
		return r.applyCommandRule(u.Root, "+@all")
	case "nocommands":
		return r.applyCommandRule(u.Root, "-@all")
	}
	switch rule[0] {
	case '>', '<', '#', '!':
		return applyPasswordRule(u, rule)
	case '+', '-':
		return r.applyCommandRule(u.Root, rule)
	case '~', '%':
		return applyKeyRule(u.Root, rule)
	case '&':
		return applyChannelRule(u.Root, rule)
	default:
		return ruleErr(rule, "Syntax error")
	}
}

func applyPasswordRule(u *User, rule string) error {
	if len(rule) < 2 {
		return ruleErr(rule, "Syntax error")
	}
	body := rule[1:]
	switch rule[0] {
	case '>':
		h := sha256.Sum256([]byte(body))
		if err := checkPasswordCapacity(u, rule, h); err != nil {
			return err
		}
		addPasswordHash(u, h)
		u.NoPass = false
	case '<':
		if !removePasswordHash(u, sha256.Sum256([]byte(body))) {
			return ruleErr(rule, "No such password")
		}
	case '#':
		h, err := parsePasswordHash(body)
		if err != nil {
			return ruleErr(rule, err.Error())
		}
		if err := checkPasswordCapacity(u, rule, h); err != nil {
			return err
		}
		addPasswordHash(u, h)
		u.NoPass = false
	case '!':
		h, err := parsePasswordHash(body)
		if err != nil {
			return ruleErr(rule, err.Error())
		}
		if !removePasswordHash(u, h) {
			return ruleErr(rule, "No such password")
		}
	}
	return nil
}

func parsePasswordHash(s string) ([sha256.Size]byte, error) {
	var out [sha256.Size]byte
	if len(s) != sha256.Size*2 {
		return out, errors.New("Invalid password hash")
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return out, errors.New("Invalid password hash")
		}
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return out, errors.New("Invalid password hash")
	}
	copy(out[:], b)
	return out, nil
}

func addPasswordHash(u *User, h [sha256.Size]byte) {
	if slices.Contains(u.passwordHashes, h) {
		return
	}
	u.passwordHashes = append(u.passwordHashes, h)
}

// checkPasswordCapacity 在新增口令哈希前校验数量上限（去重后仍超限则拒绝）。
func checkPasswordCapacity(u *User, rule string, h [sha256.Size]byte) error {
	if !slices.Contains(u.passwordHashes, h) && len(u.passwordHashes) >= MaxPasswords {
		return ruleErr(rule, "Too many passwords")
	}
	return nil
}

func removePasswordHash(u *User, h [sha256.Size]byte) bool {
	for i, existing := range u.passwordHashes {
		if existing == h {
			u.passwordHashes = append(u.passwordHashes[:i], u.passwordHashes[i+1:]...)
			return true
		}
	}
	return false
}

func applyKeyRule(rs *RuleSet, rule string) error {
	if rule == "allkeys" || rule == "resetkeys" {
		if rule == "allkeys" {
			return applyKeyRule(rs, "~*")
		}
		rs.keys = nil
		return nil
	}
	read, write := true, true
	pattern := ""
	switch {
	case strings.HasPrefix(rule, "%R~"):
		read, write, pattern = true, false, rule[len("%R~"):]
	case strings.HasPrefix(rule, "%W~"):
		read, write, pattern = false, true, rule[len("%W~"):]
	case strings.HasPrefix(rule, "%RW~"):
		read, write, pattern = true, true, rule[len("%RW~"):]
	case strings.HasPrefix(rule, "~"):
		pattern = rule[1:]
	default:
		return ruleErr(rule, "Syntax error")
	}
	if pattern == "" {
		return ruleErr(rule, "Syntax error")
	}
	if err := checkPatternLen(rule, pattern); err != nil {
		return err
	}
	kp := KeyPattern{Pattern: pattern, Read: read, Write: write}
	if slices.Contains(rs.keys, kp) {
		return nil
	}
	if len(rs.keys) >= MaxKeyPatterns {
		return ruleErr(rule, "Too many key patterns")
	}
	rs.keys = append(rs.keys, kp)
	return nil
}

func applyChannelRule(rs *RuleSet, rule string) error {
	if rule == "resetchannels" {
		rs.channels = nil
		return nil
	}
	if rule == "allchannels" {
		rule = "&*"
	}
	if !strings.HasPrefix(rule, "&") || len(rule) < 2 {
		return ruleErr(rule, "Syntax error")
	}
	pattern := rule[1:]
	if err := checkPatternLen(rule, pattern); err != nil {
		return err
	}
	if !containsString(rs.channels, pattern) {
		if len(rs.channels) >= MaxChannels {
			return ruleErr(rule, "Too many channel patterns")
		}
		rs.channels = append(rs.channels, pattern)
	}
	return nil
}

func (r *Registry) applyCommandRule(rs *RuleSet, rule string) error {
	if len(rule) < 2 || (rule[0] != '+' && rule[0] != '-') {
		return ruleErr(rule, "Syntax error")
	}
	if len(rs.commands) >= MaxCommandRules {
		return ruleErr(rule, "Too many command rules")
	}
	plus := rule[0] == '+'
	body := rule[1:]
	if body == "" {
		return ruleErr(rule, "Syntax error")
	}
	if strings.HasPrefix(body, "@") {
		return r.applyCategoryRule(rs, rule, body[1:], plus)
	}
	lower := strings.ToLower(body)
	if strings.Contains(lower, "|") {
		if r.catalog.CommandExists(lower) {
			if plus {
				r.setLeafAllowed(rs, lower)
			} else {
				r.clearLeafAllowed(rs, lower)
			}
			rs.commands = append(rs.commands, string(rule[0])+lower)
			return nil
		}
		base, firstArg, _ := strings.Cut(lower, "|")
		if plus && r.catalog.CommandExists(base) && len(r.catalog.ExpandCommand(base)) == 1 {
			if rs.firstArgs[base] == nil {
				rs.firstArgs[base] = map[string]struct{}{}
			}
			rs.firstArgs[base][firstArg] = struct{}{}
			rs.commands = append(rs.commands, "+"+base+"|"+firstArg)
			return nil
		}
		return ruleErr(rule, "Unknown command or category name in ACL")
	}
	if !r.catalog.CommandExists(lower) {
		return ruleErr(rule, "Unknown command or category name in ACL")
	}
	leaves := r.catalog.ExpandCommand(lower)
	for _, leaf := range leaves {
		if plus {
			r.setLeafAllowed(rs, leaf)
		} else {
			r.clearLeafAllowed(rs, leaf)
		}
	}
	rs.commands = append(rs.commands, string(rule[0])+lower)
	return nil
}

func (r *Registry) applyCategoryRule(rs *RuleSet, rule, category string, plus bool) error {
	cat := strings.ToLower(category)
	leaves := r.categoryLeaves(cat)
	if cat != "all" && !r.catalog.CategoryExists(cat) {
		return ruleErr(rule, "Unknown category '"+category+"'")
	}
	if cat == "all" && len(leaves) == 0 {
		leaves = r.catalog.AllCommands()
	}
	for _, leaf := range leaves {
		if plus {
			r.setLeafAllowed(rs, leaf)
		} else {
			r.clearLeafAllowed(rs, leaf)
		}
	}
	sign := "-"
	if plus {
		sign = "+"
	}
	if cat == "all" && !plus {
		rs.commands = []string{"-@all"}
		return nil
	}
	if len(rs.commands) >= MaxCommandRules {
		return ruleErr(rule, "Too many command rules")
	}
	rs.commands = append(rs.commands, sign+"@"+cat)
	return nil
}

func (r *Registry) setLeafAllowed(rs *RuleSet, leaf string) {
	if leaf == "@all" || leaf == "all" {
		for _, l := range r.catalog.AllCommands() {
			rs.allowed[l] = struct{}{}
			delete(rs.firstArgs, l)
		}
		return
	}
	rs.allowed[leaf] = struct{}{}
	delete(rs.firstArgs, leaf)
}

func (r *Registry) clearLeafAllowed(rs *RuleSet, leaf string) {
	if leaf == "@all" || leaf == "all" {
		rs.allowed = map[string]struct{}{}
		rs.firstArgs = map[string]map[string]struct{}{}
		return
	}
	delete(rs.allowed, leaf)
	delete(rs.firstArgs, leaf)
}

func (r *Registry) normalizeRuleSet(rs *RuleSet) {
	total := len(r.catalog.AllCommands())
	rs.allLeaves = total
	if total > 0 && len(rs.allowed) >= total && len(rs.firstArgs) == 0 {
		rs.commands = []string{"+@all"}
		return
	}
	if len(rs.allowed) == 0 && len(rs.firstArgs) == 0 {
		rs.commands = []string{"-@all"}
	}
}

// categoryLeaves 返回类别对应叶子命令；@all 由调用方按全量命令处理。
func (r *Registry) categoryLeaves(cat string) []string {
	if cat == "all" {
		return r.catalog.AllCommands()
	}
	return r.catalog.CategoryCommands(cat)
}

// ParseUserLine 解析 aclfile/配置中的 "user <name> <rules...>" 行并应用到
// 已有用户（不存在则新建）。
func (r *Registry) ParseUserLine(users map[string]*User, line string) error {
	tokens, err := splitACLLine(line)
	if err != nil {
		return err
	}
	if len(tokens) < 2 || tokens[0] != "user" {
		return fmt.Errorf("invalid ACL user line: %q", line)
	}
	name := tokens[1]
	if err := checkUserName(name); err != nil {
		return err
	}
	u := users[name]
	if u != nil {
		u = u.clone()
	} else {
		// 预留 default 槽位，保证含 default 的总用户数不超过 MaxUsers。
		if len(users) >= MaxUsers-1 {
			return ErrTooManyUsers
		}
		u = newUser(name)
	}
	if err := r.applyRules(u, tokens[2:]); err != nil {
		return err
	}
	users[name] = u
	return nil
}

func splitACLLine(line string) ([]string, error) {
	line = strings.TrimSpace(line)
	if line == "" || strings.HasPrefix(line, "#") {
		return nil, nil
	}
	var tokens []string
	var cur []byte
	inQuote := false
	parenDepth := 0
	escaped := false
	flush := func() {
		if len(cur) > 0 {
			tokens = append(tokens, string(cur))
			cur = cur[:0]
		}
	}
	// 按字节扫描：ACL key/channel 模式是任意字节串，非法 UTF-8 字节必须原样保留
	// （rune 迭代会把每个非法字节展开为 U+FFFD，破坏模式内容与长度）。
	for i := 0; i < len(line); i++ {
		c := line[i]
		if escaped {
			cur = append(cur, c)
			escaped = false
			continue
		}
		if c == '\\' && inQuote {
			escaped = true
			// selector 内保留转义反斜杠，供内层 splitACLLine 重解析。
			if parenDepth > 0 {
				cur = append(cur, c)
			}
			continue
		}
		if c == '"' {
			inQuote = !inQuote
			// selector 内保留引号字符（顶层 tokenize 不剥引号），避免含空格/二进制
			// 模式在 selector 重解析时丢失；root 级（parenDepth==0）仍剥引号。
			if parenDepth > 0 {
				cur = append(cur, c)
			}
			continue
		}
		if !inQuote {
			switch c {
			case '(':
				parenDepth++
			case ')':
				if parenDepth > 0 {
					parenDepth--
				}
			}
		}
		if !inQuote && parenDepth == 0 && (c == ' ' || c == '\t') {
			flush()
			continue
		}
		cur = append(cur, c)
	}
	if inQuote || parenDepth != 0 {
		return nil, errors.New("unterminated ACL line")
	}
	flush()
	return tokens, nil
}
