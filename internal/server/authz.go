package server

import (
	"fmt"
	"strings"

	"github.com/lbp0200/BoltDB/internal/acl"
	"github.com/lbp0200/BoltDB/internal/logger"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

const noAuthMessage = "NOAUTH Authentication required."

// InitACL 初始化 ACL 注册表；配置/文件非法时返回错误（main 启动 fail-fast）。
func (h *Handler) InitACL() error {
	_ = h.ensureACL()
	return h.aclErr
}

func (h *Handler) ensureACL() *acl.Registry {
	h.aclOnce.Do(func() {
		opts := acl.Options{
			ACLFile:     h.ACLFile,
			InlineUsers: h.ACLInlineUsers,
		}
		reg, err := acl.NewRegistry(getACLCatalog(), opts)
		if err != nil {
			h.aclErr = err
			logger.Logger.Error().Err(err).Msg("ACL 初始化失败，退回默认无认证配置")
			reg, _ = acl.NewRegistry(getACLCatalog(), acl.Options{})
		}
		h.aclReg = reg
	})
	return h.aclReg
}

// currentUser 返回连接当前绑定的用户；空 principal 时按 default 自动登录规则解析。
func (h *Handler) currentUser(state *connState) *acl.User {
	if state == nil {
		return nil
	}
	state.mu.Lock()
	name := state.principal
	state.mu.Unlock()
	if name == "" {
		name = h.ensureACL().AutoLoginUser()
	}
	if name == "" {
		return nil
	}
	return h.ensureACL().GetUser(name)
}

func (h *Handler) currentUsername(state *connState) string {
	user := h.currentUser(state)
	if user != nil {
		return user.Name
	}
	return ""
}

// checkAuthentication 实现认证门禁；AUTH/HELLO/QUIT/RESET 允许未认证执行。
func (h *Handler) checkAuthentication(state *connState, cmd string) proto.RESP {
	if h.currentUser(state) != nil {
		return nil
	}
	switch cmd {
	case "AUTH", "HELLO", "QUIT", "RESET":
		return nil
	}
	return proto.NewError(noAuthMessage)
}

// channelAllowedForState 供 PUBSUB 自省按当前用户 channel 规则过滤；
// 用户不存在时返回 false（调用方通常已通过鉴权）。
func (h *Handler) channelAllowedForState(state *connState, channel string) bool {
	user := h.currentUser(state)
	if user == nil {
		return false
	}
	if h.ensureACL().IsUnrestricted(user) {
		return true
	}
	return user.AllowsChannel(channel)
}

func (h *Handler) filterACLChannels(state *connState, channels []string) []string {
	if len(channels) == 0 {
		return channels
	}
	user := h.currentUser(state)
	if user == nil {
		return []string{}
	}
	if h.ensureACL().IsUnrestricted(user) {
		return channels
	}
	out := make([]string, 0, len(channels))
	for _, ch := range channels {
		if user.AllowsChannel(ch) {
			out = append(out, ch)
		}
	}
	return out
}

// buildACLRequest 从命令目录提取 key/channel 需求。
func buildACLRequest(leaf string, args [][]byte) acl.Request {
	req := acl.Request{Leaf: leaf}
	if len(args) > 0 {
		req.FirstArg = string(args[0])
	}
	catalog := getACLCatalog()
	req.Keys = catalog.keyRequirements(leaf, args)
	req.Channels = catalog.channelRequirements(leaf, args)
	return req
}

// isNoAuthCommand 返回是否属于连接/认证免 ACL 命令。
func isNoAuthCommand(cmd string) bool {
	switch cmd {
	case "AUTH", "HELLO", "QUIT", "RESET":
		return true
	default:
		return false
	}
}

// authorizeCommand 执行认证后的 ACL 权限检查；返回 nil 表示允许。
func (h *Handler) authorizeCommand(state *connState, cmd string, args [][]byte) proto.RESP {
	if isNoAuthCommand(cmd) {
		return nil
	}
	reg := h.ensureACL()
	gen := reg.Generation()
	// 连接级快路径：(principal, ACL 版本) 未变且用户全放行时跳过目录解析与评估。
	state.mu.Lock()
	if state.aclFastGen == gen && state.aclFastPrincipal == state.principal && state.aclFastUnrestricted {
		state.mu.Unlock()
		return nil
	}
	principal := state.principal
	state.mu.Unlock()

	name := principal
	if name == "" {
		name = reg.AutoLoginUser()
	}
	if name == "" {
		return proto.NewError(noAuthMessage)
	}
	user := reg.GetUser(name)
	if user == nil {
		return proto.NewError(noAuthMessage)
	}
	unrestricted := reg.IsUnrestricted(user)
	state.mu.Lock()
	state.aclFastGen = gen
	state.aclFastPrincipal = principal
	state.aclFastUnrestricted = unrestricted
	state.mu.Unlock()
	if unrestricted {
		return nil
	}
	catalog := getACLCatalog()
	leaf, recognized, unknownSub := catalog.resolveACLLeaf(cmd, args)
	if !recognized || unknownSub {
		return nil
	}
	decision := reg.Evaluate(user, buildACLRequest(leaf, args))
	if decision.Allowed {
		return nil
	}
	h.logACLEvent(state, decision.Reason, decision.Object, user.Name)
	if state.inScript {
		return aclScriptDenyError(user.Name, decision)
	}
	return aclDenyError(user.Name, decision)
}

func aclScriptDenyError(username string, d acl.Decision) proto.RESP {
	switch d.Reason {
	case "key":
		return proto.NewError("ERR ACL failure in script: No permissions to access a key")
	case "channel":
		return proto.NewError("ERR ACL failure in script: No permissions to access a channel")
	default:
		return proto.NewError(fmt.Sprintf(
			"ERR ACL failure in script: User %s has no permissions to run the '%s' command",
			username, d.Object))
	}
}

func aclDenyError(username string, d acl.Decision) proto.RESP {
	switch d.Reason {
	case "key":
		return proto.NewError("NOPERM No permissions to access a key")
	case "channel":
		return proto.NewError("NOPERM No permissions to access a channel")
	default:
		return proto.NewError(fmt.Sprintf(
			"NOPERM User %s has no permissions to run the '%s' command", username, d.Object))
	}
}

// dryRunMessage 返回 ACL DRYRUN 的 OK / 拒绝说明文本。
func (h *Handler) dryRunMessage(user *acl.User, leaf string, args [][]byte) string {
	decision := h.ensureACL().Evaluate(user, buildACLRequest(leaf, args))
	if decision.Allowed {
		return "OK"
	}
	switch decision.Reason {
	case "key":
		return fmt.Sprintf("User %s has no permissions to access the '%s' key", user.Name, decision.Object)
	case "channel":
		return fmt.Sprintf("User %s has no permissions to access the '%s' channel", user.Name, decision.Object)
	default:
		return fmt.Sprintf("User %s has no permissions to run the '%s' command", user.Name, decision.Object)
	}
}

func (h *Handler) logACLEvent(state *connState, reason, object, username string) {
	if h.aclReg == nil && h.aclErr != nil {
		return
	}
	reg := h.ensureACL()
	if reg == nil {
		return
	}
	context := "toplevel"
	clientInfo := "user=" + username
	if state != nil {
		state.mu.Lock()
		if state.inTransaction || state.inExec {
			context = "multi"
		}
		ci := state.clientInfo
		cmd := state.currentCmd
		principal := state.principal
		if ci != nil {
			clientInfo = fmt.Sprintf(
				"id=%d addr=%s name=%s user=%s cmd=%s resp=%d",
				ci.ID, ci.Addr, ci.Name, principal, strings.ToLower(cmd), state.respVersion)
		} else {
			clientInfo = fmt.Sprintf("user=%s cmd=%s resp=%d", principal, strings.ToLower(cmd), state.respVersion)
		}
		state.mu.Unlock()
	}
	reg.Log().Add(acl.LogAdd{
		Reason:     reason,
		Context:    context,
		Object:     object,
		Username:   username,
		ClientInfo: clientInfo,
	})
}

// logFailedAuth 记录 AUTH/HELLO 认证失败。
func (h *Handler) logFailedAuth(state *connState, username string) {
	h.logACLEvent(state, "auth", "AUTH", username)
}

// reconcileUserSessions 在 ACL SETUSER 修改 channel 相关规则后，逐订阅复核该
// 用户的活跃订阅连接。Redis 8.2.1 实测语义（raw-RESP 探针）：任一现有订阅不再
// 被允许即断开整个连接（不做部分退订）；全部订阅仍被允许的连接保持存活。
func (h *Handler) reconcileUserSessions(username string, rules []string) {
	channelChanged := false
	for _, rule := range rules {
		if strings.HasPrefix(rule, "&") || rule == "allchannels" || rule == "resetchannels" ||
			rule == "reset" {
			channelChanged = true
			break
		}
	}
	if !channelChanged {
		return
	}
	user := h.ensureACL().GetUser(username)
	if user == nil {
		return
	}
	unrestricted := h.ensureACL().IsUnrestricted(user)
	type killTarget struct {
		cancel func()
		close  func() error
	}
	targets := make([]killTarget, 0)
	h.connsMu.RLock()
	for st, meta := range h.conns {
		st.mu.Lock()
		principal := st.principal
		sub := st.subscriber
		cancel := st.cancel
		st.mu.Unlock()
		if principal != username || sub == nil {
			continue
		}
		if unrestricted || h.userSubscriptionsAllowed(user, sub) {
			continue
		}
		conn := meta.conn
		closeFn := func() error {
			if conn == nil {
				return nil
			}
			return conn.Close()
		}
		targets = append(targets, killTarget{cancel: cancel, close: closeFn})
	}
	h.connsMu.RUnlock()
	for _, t := range targets {
		if t.cancel != nil {
			t.cancel()
		}
		_ = t.close()
	}
}

// userSubscriptionsAllowed 逐订阅复核：普通/分片通道按 glob 匹配、PSUBSCRIBE
// 模式按字面匹配（与授权时 channelRequirements 的语义一致）。
func (h *Handler) userSubscriptionsAllowed(user *acl.User, sub *store.Subscriber) bool {
	channels, shardChannels, patterns := sub.SubscriptionSnapshot()
	for _, ch := range channels {
		if !user.AllowsChannel(ch) {
			return false
		}
	}
	for _, ch := range shardChannels {
		if !user.AllowsChannel(ch) {
			return false
		}
	}
	for _, p := range patterns {
		if !user.AllowsPatternLiteral(p) {
			return false
		}
	}
	return true
}

// disconnectUserSessions 关闭绑定到指定用户名的连接（ACL DELUSER 语义）。
func (h *Handler) disconnectUserSessions(names []string) int {
	if len(names) == 0 {
		return 0
	}
	targets := make(map[string]struct{}, len(names))
	for _, name := range names {
		targets[name] = struct{}{}
	}
	toClose := make([]struct {
		state  *connState
		cancel func()
		close  func() error
	}, 0)
	h.connsMu.RLock()
	for st, meta := range h.conns {
		st.mu.Lock()
		principal := st.principal
		cancel := st.cancel
		st.mu.Unlock()
		if _, ok := targets[principal]; !ok {
			continue
		}
		conn := meta.conn
		closeFn := func() error {
			if conn == nil {
				return nil
			}
			return conn.Close()
		}
		toClose = append(toClose, struct {
			state  *connState
			cancel func()
			close  func() error
		}{state: st, cancel: cancel, close: closeFn})
	}
	h.connsMu.RUnlock()
	for _, t := range toClose {
		if t.cancel != nil {
			t.cancel()
		}
		_ = t.close()
		t.state.mu.Lock()
		t.state.principal = ""
		t.state.mu.Unlock()
	}
	return len(toClose)
}
