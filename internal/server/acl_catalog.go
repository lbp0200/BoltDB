package server

import (
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/lbp0200/BoltDB/internal/acl"
)

type aclLeafMeta struct {
	Categories []string
	KeySpecs   []aclKeySpec
}

type aclKeySpec struct {
	BeginIndex       int
	BeginKeyword     string
	KeywordStartFrom int
	LastKey          int
	KeyStep          int
	Limit            int
	KeyNum           bool
	KeyNumIdx        int
	FirstKey         int
	Read             bool
	Write            bool
	Any              bool
	VariableFlags    bool
}

type commandCatalog struct {
	meta       map[string]aclLeafMeta
	leaves     []string
	categories map[string][]string
	catNames   []string
	containers map[string]bool
}

var (
	aclCatalogOnce sync.Once
	aclCatalogInst *commandCatalog
)

func getACLCatalog() *commandCatalog {
	aclCatalogOnce.Do(func() {
		aclCatalogInst = buildACLCommandCatalog()
	})
	return aclCatalogInst
}

func buildACLCommandCatalog() *commandCatalog {
	cat := &commandCatalog{
		meta:       make(map[string]aclLeafMeta, len(aclRedisLeafMeta)+len(commandRegistry)),
		categories: map[string][]string{},
		containers: map[string]bool{},
	}
	maps.Copy(cat.meta, aclRedisLeafMeta)
	for _, ci := range commandRegistry {
		leaf := strings.ToLower(ci.name)
		if _, ok := cat.meta[leaf]; ok {
			continue
		}
		cat.meta[leaf] = aclLeafMeta{
			Categories: fallbackACLCategories(ci),
			KeySpecs:   legacyACLKeySpecs(ci),
		}
	}
	overrideBoltOnlyACLMeta(cat)
	for leaf, meta := range cat.meta {
		cat.leaves = append(cat.leaves, leaf)
		for _, category := range meta.Categories {
			category = normalizeACLCategory(category)
			if category == "" {
				continue
			}
			cat.categories[category] = append(cat.categories[category], leaf)
		}
		if root, _, ok := strings.Cut(leaf, "|"); ok {
			cat.containers[root] = true
		}
	}
	sort.Strings(cat.leaves)
	for category := range cat.categories {
		sort.Strings(cat.categories[category])
	}
	cat.catNames = buildACLCategoryNames(cat.categories)
	return cat
}

func normalizeACLCategory(category string) string {
	return strings.ToLower(strings.TrimPrefix(category, "@"))
}

func buildACLCategoryNames(index map[string][]string) []string {
	base := []string{
		"keyspace", "read", "write", "set", "sortedset", "list", "hash", "string",
		"bitmap", "hyperloglog", "geo", "stream", "pubsub", "admin", "fast", "slow",
		"blocking", "dangerous", "connection", "transaction", "scripting", "json", "timeseries",
	}
	seen := make(map[string]bool, len(base))
	out := make([]string, 0, len(base))
	for _, c := range base {
		seen[c] = true
		out = append(out, c)
	}
	extra := make([]string, 0)
	for c := range index {
		if !seen[c] {
			extra = append(extra, c)
		}
	}
	sort.Strings(extra)
	return append(out, extra...)
}

func hasCommandFlag(flags []commandFlag, want commandFlag) bool {
	return slices.Contains(flags, want)
}

func fallbackACLCategories(ci cmdInfo) []string {
	cats := []string{}
	if strings.HasPrefix(ci.name, "JSON.") {
		cats = append(cats, "json")
	}
	if strings.HasPrefix(ci.name, "TS.") {
		cats = append(cats, "timeseries")
	}
	if hasCommandFlag(ci.flags, flagWrite) {
		cats = append(cats, "write")
	}
	if hasCommandFlag(ci.flags, flagReadonly) {
		cats = append(cats, "read")
	}
	if hasCommandFlag(ci.flags, flagAdmin) {
		cats = append(cats, "admin")
	}
	if hasCommandFlag(ci.flags, flagPubSub) {
		cats = append(cats, "pubsub")
	}
	if len(cats) == 0 {
		cats = append(cats, "slow")
	}
	return cats
}

func legacyACLKeySpecs(ci cmdInfo) []aclKeySpec {
	if ci.firstKey <= 0 || len(ci.name) == 0 {
		return nil
	}
	step := ci.step
	if step <= 0 {
		step = 1
	}
	lastKey := ci.lastKey
	if lastKey >= 0 {
		lastKey -= ci.firstKey
	}
	spec := aclKeySpec{
		BeginIndex: ci.firstKey,
		LastKey:    lastKey,
		KeyStep:    step,
	}
	switch {
	case hasCommandFlag(ci.flags, flagWrite) && hasCommandFlag(ci.flags, flagReadonly):
		spec.Read, spec.Write = true, true
	case hasCommandFlag(ci.flags, flagWrite):
		spec.Write = true
	case hasCommandFlag(ci.flags, flagReadonly):
		spec.Read = true
	default:
		spec.Any = true
	}
	return []aclKeySpec{spec}
}

func overrideBoltOnlyACLMeta(cat *commandCatalog) {
	setMeta := func(leaf string, cats []string, specs []aclKeySpec) {
		meta, ok := cat.meta[leaf]
		if !ok {
			return
		}
		meta.Categories = cats
		meta.KeySpecs = specs
		cat.meta[leaf] = meta
	}
	readKey := []aclKeySpec{{BeginIndex: 1, LastKey: 0, KeyStep: 1, Read: true}}
	writeKey := []aclKeySpec{{BeginIndex: 1, LastKey: 0, KeyStep: 1, Write: true}}
	setMeta("pfinfo", []string{"hyperloglog", "read", "fast"}, readKey)
	setMeta("bitlen", []string{"bitmap", "read", "fast"}, readKey)
	setMeta("json.set", []string{"json", "write"}, writeKey)
	setMeta("json.del", []string{"json", "write"}, writeKey)
	setMeta("json.clear", []string{"json", "write"}, writeKey)
	setMeta("json.arrappend", []string{"json", "write"}, writeKey)
	setMeta("json.numincrby", []string{"json", "write"}, writeKey)
	setMeta("json.nummultby", []string{"json", "write"}, writeKey)
	setMeta("json.get", []string{"json", "read"}, readKey)
	setMeta("json.type", []string{"json", "read"}, readKey)
	setMeta("json.arrlen", []string{"json", "read"}, readKey)
	setMeta("json.objkeys", []string{"json", "read"}, readKey)
	setMeta("json.mget", []string{"json", "read"}, readKey)
	setMeta("json.debug", []string{"json", "read"}, readKey)
	setMeta("ts.create", []string{"timeseries", "write"}, writeKey)
	setMeta("ts.add", []string{"timeseries", "write"}, writeKey)
	setMeta("ts.del", []string{"timeseries", "write"}, writeKey)
	setMeta("ts.incrby", []string{"timeseries", "write"}, writeKey)
	setMeta("ts.get", []string{"timeseries", "read"}, readKey)
	setMeta("ts.range", []string{"timeseries", "read"}, readKey)
	setMeta("ts.revrange", []string{"timeseries", "read"}, readKey)
	setMeta("ts.info", []string{"timeseries", "read"}, readKey)
	setMeta("ts.len", []string{"timeseries", "read"}, readKey)
	setMeta("ts.mget", []string{"timeseries", "read"}, nil)
	setMeta("ts.mrange", []string{"timeseries", "read"}, nil)
	setMeta("ts.mrevrange", []string{"timeseries", "read"}, nil)
	setMeta("ts.queryindex", []string{"timeseries", "read"}, nil)
	setMeta("xcfgset", []string{"stream", "write"}, writeKey)
	setMeta("xnack", []string{"stream", "write"}, writeKey)
	setMeta("xackdel", []string{"stream", "write"}, writeKey)
	setMeta("xdelex", []string{"stream", "write"}, writeKey)
	// Vector Set（模块命令，aclRedisLeafMeta 未含，fallback 已建条目，此处对齐 @vectorset 类别）。
	setMeta("vadd", []string{"vectorset", "write", "fast"}, writeKey)
	setMeta("vrem", []string{"vectorset", "write", "fast"}, writeKey)
	setMeta("vsetattr", []string{"vectorset", "write", "fast"}, writeKey)
	setMeta("vsim", []string{"vectorset", "read", "slow"}, readKey)
	setMeta("vcard", []string{"vectorset", "read", "fast"}, readKey)
	setMeta("vdim", []string{"vectorset", "read", "fast"}, readKey)
	setMeta("vemb", []string{"vectorset", "read", "fast"}, readKey)
	setMeta("vgetattr", []string{"vectorset", "read", "fast"}, readKey)
	setMeta("vinfo", []string{"vectorset", "read", "fast"}, readKey)
	setMeta("vismember", []string{"vectorset", "read", "fast"}, readKey)
	setMeta("vlinks", []string{"vectorset", "read", "fast"}, readKey)
	setMeta("vrandmember", []string{"vectorset", "read", "fast"}, readKey)
	// Lua 脚本（@scripting；key 权限由脚本内 redis.call 继承调用者身份）。
	setMeta("eval", []string{"scripting", "write", "slow"}, nil)
	setMeta("evalsha", []string{"scripting", "write", "slow"}, nil)
	setMeta("eval_ro", []string{"scripting", "read", "slow"}, nil)
	setMeta("evalsha_ro", []string{"scripting", "read", "slow"}, nil)
	setMeta("script", []string{"scripting", "slow"}, nil)
	setMeta("function", []string{"scripting", "slow"}, nil)
	setMeta("fcall", []string{"scripting", "write", "slow"}, nil)
	setMeta("fcall_ro", []string{"scripting", "read", "slow"}, nil)
}

func (c *commandCatalog) CommandExists(leaf string) bool {
	_, ok := c.meta[leaf]
	return ok
}

func (c *commandCatalog) ExpandCommand(name string) []string {
	if !c.CommandExists(name) {
		return nil
	}
	out := []string{name}
	prefix := name + "|"
	for _, leaf := range c.leaves {
		if strings.HasPrefix(leaf, prefix) {
			out = append(out, leaf)
		}
	}
	return out
}

func (c *commandCatalog) Categories() []string {
	return append([]string(nil), c.catNames...)
}

func (c *commandCatalog) CategoryExists(category string) bool {
	category = normalizeACLCategory(category)
	if category == "all" {
		return true
	}
	_, ok := c.categories[category]
	return ok
}

func (c *commandCatalog) CategoryCommands(category string) []string {
	category = normalizeACLCategory(category)
	if category == "all" {
		return append([]string(nil), c.leaves...)
	}
	return append([]string(nil), c.categories[category]...)
}

func (c *commandCatalog) AllCommands() []string {
	return append([]string(nil), c.leaves...)
}

// resolveACLLeaf 解析实际叶子命令；unknownSub=true 表示容器命令收到未注册子命令，
// 此时交给现有 handler 返回 unknown subcommand（先于 ACL 校验）。
func (c *commandCatalog) resolveACLLeaf(cmd string, args [][]byte) (leaf string, recognized bool, unknownSub bool) {
	root := strings.ToLower(cmd)
	if _, ok := c.meta[root]; !ok {
		return "", false, false
	}
	if c.containers[root] && len(args) > 0 {
		sub := strings.ToLower(string(args[0]))
		cand := root + "|" + sub
		if _, ok := c.meta[cand]; ok {
			return cand, true, false
		}
		return "", true, true
	}
	return root, true, false
}

func (c *commandCatalog) keyRequirements(leaf string, args [][]byte) []acl.KeyRequirement {
	switch leaf {
	case "set":
		return extractSetKeys(args)
	case "bitfield":
		return extractBitfieldKeys(args)
	case "sort", "sort_ro":
		return extractSortKeys(leaf, args)
	case "migrate":
		return extractMigrateKeys(args)
	case "json.mget":
		return extractJSONMGetKeys(args)
	case "xread", "xreadgroup":
		return extractXReadKeys(args)
	}
	meta, ok := c.meta[leaf]
	if !ok {
		return nil
	}
	out := make([]acl.KeyRequirement, 0, 2)
	for _, spec := range meta.KeySpecs {
		for _, key := range expandACLKeySpec(spec, args) {
			req := acl.KeyRequirement{Key: key, Any: spec.Any}
			if !spec.Any {
				req.NeedRead = spec.Read
				req.NeedWrite = spec.Write
			}
			out = append(out, req)
		}
	}
	return out
}

func expandACLKeySpec(spec aclKeySpec, args [][]byte) []string {
	begin := spec.BeginIndex - 1
	if spec.BeginKeyword != "" {
		start := 0
		switch {
		case spec.KeywordStartFrom > 0:
			start = spec.KeywordStartFrom - 1
		case spec.KeywordStartFrom < 0:
			start = len(args) + spec.KeywordStartFrom
		}
		start = max(0, min(start, len(args)))
		found := -1
		for i := start; i < len(args); i++ {
			if strings.EqualFold(string(args[i]), spec.BeginKeyword) {
				found = i
				break
			}
		}
		if found < 0 {
			return nil
		}
		begin = found + 1
	}
	if begin < 0 || begin >= len(args) {
		return nil
	}
	if spec.KeyNum {
		numIdx := begin + spec.KeyNumIdx
		if numIdx < 0 || numIdx >= len(args) {
			return nil
		}
		count, err := strconv.Atoi(string(args[numIdx]))
		if err != nil || count < 0 {
			return nil
		}
		step := spec.KeyStep
		if step <= 0 {
			step = 1
		}
		first := begin + spec.FirstKey
		out := make([]string, 0, count)
		for j := range count {
			idx := first + j*step
			if idx < 0 || idx >= len(args) {
				break
			}
			out = append(out, string(args[idx]))
		}
		return out
	}
	end := len(args) + spec.LastKey
	if spec.LastKey >= 0 {
		end = begin + spec.LastKey
	}
	end = min(end, len(args)-1)
	if end < begin {
		return nil
	}
	step := spec.KeyStep
	if step <= 0 {
		step = 1
	}
	out := make([]string, 0, 4)
	for i := begin; i <= end; i += step {
		out = append(out, string(args[i]))
		if spec.Limit > 0 && len(out) >= spec.Limit {
			break
		}
	}
	return out
}

func extractSetKeys(args [][]byte) []acl.KeyRequirement {
	if len(args) < 1 {
		return nil
	}
	req := acl.KeyRequirement{Key: string(args[0]), NeedWrite: true}
	for _, arg := range args[min(2, len(args)):] {
		if strings.EqualFold(string(arg), "GET") {
			req.NeedRead = true
			break
		}
	}
	return []acl.KeyRequirement{req}
}

func extractBitfieldKeys(args [][]byte) []acl.KeyRequirement {
	if len(args) < 1 {
		return nil
	}
	read, write := false, false
	for _, arg := range args[1:] {
		switch strings.ToUpper(string(arg)) {
		case "GET":
			read = true
		case "SET", "INCRBY":
			write = true
		}
	}
	if !read && !write {
		write = true
	}
	return []acl.KeyRequirement{{Key: string(args[0]), NeedRead: read, NeedWrite: write}}
}

func extractSortKeys(leaf string, args [][]byte) []acl.KeyRequirement {
	if len(args) < 1 {
		return nil
	}
	out := []acl.KeyRequirement{{Key: string(args[0]), NeedRead: true}}
	if leaf == "sort_ro" {
		return out
	}
	for i := 1; i+1 < len(args); i++ {
		if strings.EqualFold(string(args[i]), "STORE") {
			out = append(out, acl.KeyRequirement{Key: string(args[i+1]), NeedWrite: true})
		}
	}
	return out
}

func extractMigrateKeys(args [][]byte) []acl.KeyRequirement {
	if len(args) < 5 {
		return nil
	}
	keys := []string{}
	if len(args[2]) > 0 {
		keys = append(keys, string(args[2]))
	}
	for i := 5; i < len(args); i++ {
		if strings.EqualFold(string(args[i]), "KEYS") {
			for _, k := range args[i+1:] {
				keys = append(keys, string(k))
			}
			break
		}
	}
	out := make([]acl.KeyRequirement, 0, len(keys))
	for _, key := range keys {
		out = append(out, acl.KeyRequirement{Key: key, NeedRead: true, NeedWrite: true})
	}
	return out
}

func extractJSONMGetKeys(args [][]byte) []acl.KeyRequirement {
	if len(args) < 2 {
		return nil
	}
	out := make([]acl.KeyRequirement, 0, len(args)-1)
	for _, arg := range args[:len(args)-1] {
		out = append(out, acl.KeyRequirement{Key: string(arg), NeedRead: true})
	}
	return out
}

func extractXReadKeys(args [][]byte) []acl.KeyRequirement {
	idx := -1
	for i, arg := range args {
		if strings.EqualFold(string(arg), "STREAMS") {
			idx = i
			break
		}
	}
	if idx < 0 || idx+1 >= len(args) {
		return nil
	}
	rest := args[idx+1:]
	half := len(rest) / 2
	out := make([]acl.KeyRequirement, 0, half)
	for _, arg := range rest[:half] {
		out = append(out, acl.KeyRequirement{Key: string(arg), NeedRead: true})
	}
	return out
}

func (c *commandCatalog) channelRequirements(leaf string, args [][]byte) []acl.ChannelRequirement {
	switch leaf {
	case "publish", "spublish":
		if len(args) >= 1 {
			return []acl.ChannelRequirement{{Name: string(args[0])}}
		}
	case "subscribe", "ssubscribe":
		out := make([]acl.ChannelRequirement, 0, len(args))
		for _, arg := range args {
			out = append(out, acl.ChannelRequirement{Name: string(arg)})
		}
		return out
	case "psubscribe":
		out := make([]acl.ChannelRequirement, 0, len(args))
		for _, arg := range args {
			out = append(out, acl.ChannelRequirement{Name: string(arg), Pattern: true})
		}
		return out
	}
	return nil
}
