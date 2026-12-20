package store

import (
	"errors"
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// String 类型统一错误文案（ST-11/ST-17：对齐 Redis 8.2.1 实测）。
var (
	errValueNotInteger = errors.New("value is not an integer or out of range")
	errIncrOverflow    = errors.New("increment or decrement would overflow")
	errDecrOverflow    = errors.New("decrement would overflow")
	errValueNotFloat   = errors.New("value is not a valid float")
	errIncrNaNInf      = errors.New("increment would produce NaN or Infinity")
)

// ParseRedisInt64 复刻 Redis string2ll 的严格整数解析：拒绝 '+'、前导零
// （"007"）、"-0"、前后空格与任何非数字尾缀（ST-11）。
func ParseRedisInt64(s string) (int64, bool) {
	if s == "" {
		return 0, false
	}
	i := 0
	negative := false
	if s[i] == '-' {
		negative = true
		i++
		if i >= len(s) {
			return 0, false
		}
	}
	// 仅 "0" 合法（"-0"/"00"/"007" 均拒）。
	if s[i] == '0' {
		if len(s) != 1 || negative {
			return 0, false
		}
		return 0, true
	}
	if s[i] < '1' || s[i] > '9' {
		return 0, false
	}
	var v uint64
	for ; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		if v > (^uint64(0))/10 {
			return 0, false
		}
		v *= 10
		d := uint64(c - '0')
		if v > ^uint64(0)-d {
			return 0, false
		}
		v += d
	}
	if negative {
		limit := uint64(1) << 63 // |MinInt64|
		if v > limit {
			return 0, false
		}
		if v == limit {
			return -1 << 63, true
		}
		return -int64(v), true
	}
	if v > uint64(1<<63-1) {
		return 0, false
	}
	return int64(v), true
}

// readStringValueInTxn 读取字符串值（解压）。s 不判活/类型，调用方已判。
func (s *BotreonStore) readStringValueInTxn(txn *badger.Txn, key string) (string, error) {
	item, err := txn.Get([]byte(s.stringKey(key)))
	if err != nil {
		return "", err
	}
	val, err := s.getValueWithDecompression(item)
	if err != nil {
		return "", err
	}
	return string(val), nil
}

// stringReadCheckInTxn 报告 key 是否为活的 string（ST-02/ST-05）：
// 缺失/已过期（含异类型死残留）→ (false, nil)；活的非 string → ErrWrongType。
func (s *BotreonStore) stringReadCheckInTxn(txn *badger.Txn, key string) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return false, err
	}
	if !alive {
		return false, nil
	}
	if keyType != KeyTypeString {
		return false, ErrWrongType
	}
	return true, nil
}

// stringDeadCleanupInTxn 清扫死键（TYPE_ 记录但值键已过期/缺失）的全部残留：
// 任意旧类型容器数据 + TYPE_。用于写路径重建前（ST-02/ST-05）。
func (s *BotreonStore) stringDeadCleanupInTxn(txn *badger.Txn, key, keyType string) error {
	if keyType == "" {
		return nil
	}
	if err := purgeContainerDataInTxn(txn, s, key, keyType); err != nil {
		return err
	}
	if keyType == KeyTypeSortedSet {
		s.markZSetDirty(key)
	}
	if err := txn.Delete(TypeOfKeyGet(key)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
		return err
	}
	return nil
}

// stringWriteCheckInTxn 是 string 原地写路径的统一前置检查（ST-02/ST-05）：
//   - 活的非 string → ErrWrongType（事务内，顺带修 TOCTOU）
//   - 死键（过期/残留）→ 清扫残留数据与 TYPE_，返回 live=false
//   - 活 string → live=true
func (s *BotreonStore) stringWriteCheckInTxn(txn *badger.Txn, key string) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return false, err
	}
	if alive {
		if keyType != KeyTypeString {
			return false, ErrWrongType
		}
		return true, nil
	}
	if keyType != "" {
		if err := s.stringDeadCleanupInTxn(txn, key, keyType); err != nil {
			return false, err
		}
	}
	return false, nil
}

// stringOverwritePrepareInTxn 为 SET 类「无条件覆盖任意类型」写路径清扫：
// 活/死的异类型容器数据 + 死 TYPE_（活 string 无需清扫）。返回旧键存活类型信息
// 供 TTL 保留判断。调用方随后写 TYPE_=string 与新值。
func (s *BotreonStore) stringOverwritePrepareInTxn(
	txn *badger.Txn,
	key string,
) (alive bool, keyType string, err error) {
	alive, keyType, err = s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return false, "", err
	}
	if alive && keyType == KeyTypeString {
		return true, keyType, nil
	}
	if keyType != "" {
		if err := purgeContainerDataInTxn(txn, s, key, keyType); err != nil {
			return false, "", err
		}
		if keyType == KeyTypeSortedSet {
			s.markZSetDirty(key)
		}
		if err := txn.Delete(TypeOfKeyGet(key)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
			return false, "", err
		}
	}
	return false, keyType, nil
}

// existingExpiryInTxn 返回 key 当前值键的过期秒级时间戳（无/已过期 → 0）。
func (s *BotreonStore) existingExpiryInTxn(txn *badger.Txn, key, keyType string) uint64 {
	valueKey, err := s.getKeyValueKey(key, keyType)
	if err != nil {
		return 0
	}
	item, err := txn.Get(valueKey)
	if err != nil {
		return 0
	}
	exp := item.ExpiresAt()
	if exp > uint64(time.Now().Unix()) {
		return exp
	}
	return 0
}

// stringFloatPrecision 匹配 x87 long double 的 64 位尾数（ST-11）。
const stringFloatPrecision = 64

// parseIncrFloat 解析 INCRBYFLOAT 的数值（long double 等价）。
//   - ±inf 文本 → errIncrNaNInf（Redis: increment would produce NaN or Infinity）
//   - nan / 非法文本 → errValueNotFloat
//
// 接受 C strtold 常见形态（"+1"、十进制/科学计数、0x 十六进制浮点），
// 拒绝空格与 Go 风格下划线分隔（Redis 不认）。
func parseIncrFloat(s string) (*big.Float, error) {
	if s == "" || strings.ContainsAny(s, " \t\r\n_") {
		return nil, errValueNotFloat
	}
	trimmed := strings.ToLower(s)
	switch trimmed {
	case "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity":
		return nil, errIncrNaNInf
	case "nan", "+nan", "-nan":
		return nil, errValueNotFloat
	}
	f, _, perr := big.ParseFloat(s, 0, stringFloatPrecision, big.ToNearestEven)
	if perr != nil {
		return nil, errValueNotFloat
	}
	if f.IsInf() {
		return nil, errIncrNaNInf
	}
	return f, nil
}

// SetArgsOptions 是 SET 可选修饰符的解析结果（server 与复制重放共用，ST-03）。
// ExpireAtSec 为秒级绝对过期时间（EX/EXAT 精确到秒；PX/PXAT 向上取整到秒，
// 与 Badger 秒级 TTL 精度一致）。
type SetArgsOptions struct {
	NX          bool
	XX          bool
	Get         bool
	KeepTTL     bool
	HasExpiry   bool
	ExpireAtSec uint64
}

// ceilDiv1000 返回 ceil(n/1000)（n>0），避免 n+999 溢出。
func ceilDiv1000(n int64) int64 {
	if n <= 0 {
		return 0
	}
	if n%1000 == 0 {
		return n / 1000
	}
	return n/1000 + 1
}

// ExpireAtSecFromOption 将 SET/GETEX 的过期选项换算成秒级绝对 Unix 时间：
// PX/PXAT 毫秒向上取整到整秒（保证不会比请求更早过期；秒级存储粒度见
// compatibility.md）；EX/EXAT 保持整秒；溢出的相对/绝对毫秒值判非法。
// nowMs 为调用方一次取得的时间戳（避免多次 time.Now 造成边界漂移）。
func ExpireAtSecFromOption(unit string, v, nowMs int64) (uint64, bool) {
	if v <= 0 {
		return 0, false
	}
	switch unit {
	case "EX":
		if v > (math.MaxInt64-nowMs)/1000 {
			return 0, false
		}
		return uint64(nowMs/1000 + v), true
	case "PX":
		if v > math.MaxInt64-nowMs {
			return 0, false
		}
		return uint64(ceilDiv1000(nowMs + v)), true
	case "EXAT":
		if v > math.MaxInt64/1000 {
			return 0, false
		}
		return uint64(v), true
	case "PXAT":
		if v <= nowMs {
			return 0, true // 过去/当前毫秒 → 立即过期（0 视为已过期）
		}
		return uint64(ceilDiv1000(v)), true
	}
	return 0, false
}

// ParseSetOptionsArgs 解析 SET 命令选项（args 为 key/value 之后的参数）。
// 校验对齐 Redis 8.2.1：
//   - EX/PX/EXAT/PXAT 互为互斥族（同族重复如 EX 1 EX 2 允许，最后一个生效）；
//     与 KEEPTTL 互斥；NX 与 XX 互斥 → "syntax error"
//   - 过期值必须为正整数（string2ll 严格解析）→ 非法文本 "value is not an
//     integer or out of range"；<=0 → "invalid expire time in 'set' command"
func ParseSetOptionsArgs(args [][]byte) (SetArgsOptions, error) {
	var out SetArgsOptions
	expiryOption := ""
	nowMs := time.Now().UnixMilli()
	for i := 0; i < len(args); {
		opt := strings.ToUpper(string(args[i]))
		i++
		switch opt {
		case "NX":
			out.NX = true
		case "XX":
			out.XX = true
		case "GET":
			out.Get = true
		case "KEEPTTL":
			out.KeepTTL = true
		case "EX", "PX", "EXAT", "PXAT":
			if i >= len(args) {
				return SetArgsOptions{}, errors.New("syntax error")
			}
			if expiryOption != "" && expiryOption != opt {
				return SetArgsOptions{}, errors.New("syntax error")
			}
			expiryOption = opt
			v, ok := ParseRedisInt64(string(args[i]))
			i++
			if !ok {
				return SetArgsOptions{}, errors.New("value is not an integer or out of range")
			}
			if v <= 0 {
				return SetArgsOptions{}, errors.New("invalid expire time in 'set' command")
			}
			sec, ok := ExpireAtSecFromOption(opt, v, nowMs)
			if !ok {
				return SetArgsOptions{}, errors.New("invalid expire time in 'set' command")
			}
			out.HasExpiry = true
			out.ExpireAtSec = sec
		default:
			return SetArgsOptions{}, errors.New("syntax error")
		}
	}
	if out.NX && out.XX {
		return SetArgsOptions{}, errors.New("syntax error")
	}
	if out.KeepTTL && out.HasExpiry {
		return SetArgsOptions{}, errors.New("syntax error")
	}
	return out, nil
}
