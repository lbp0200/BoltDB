package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/logger"
)

// toStringSlice 批量转换 [][]byte → []string（重放路径）。
func toStringSlice(bs [][]byte) []string {
	out := make([]string, len(bs))
	for i, b := range bs {
		out[i] = string(b)
	}
	return out
}

// isMissingKeyErr reports whether a Get error means the key does not exist.
// GETDEL/GETEX replicate a missing key as a nil reply (Redis semantics), so a
// missing key must NOT be treated as a replication failure — only genuine
// storage errors propagate.
func isMissingKeyErr(err error) bool {
	return errors.Is(err, ErrKeyNotFound)
}

// WriteCommand executes a write command directly against the store.
// Used by replication (executeReplicatedCommand) and can be shared
// with handler methods to eliminate command-switch duplication.
// WriteCommand executes a write command directly against the store.
// Used by replication (executeReplicatedCommand) and can be shared
// with handler methods to eliminate command-switch duplication.
func WriteCommand(ctx context.Context, s *BotreonStore, args [][]byte) error {
	if len(args) == 0 {
		return nil
	}

	// cmd 已在调用方解析，args[0] 是大写命令名
	cmd := string(args[0])

	switch cmd {
	case "SET":
		return s.writeCmdSet(ctx, cmd, args)
	case "SETEX", "PSETEX", "SETNX", "GETSET", "MSET", "MSETNX", "INCRBYFLOAT", "SETRANGE", "GETDEL":
		return s.writeCmdSetVariants(ctx, cmd, args)
	case "GETEX":
		return s.writeCmdGetEx(ctx, cmd, args)
	case "DEL", "UNLINK", "EXPIRE", "EXPIREAT", "PEXPIRE", "PEXPIREAT", "PERSIST", "RENAME", "RENAMENX", "INCR",
		"INCRBY", "DECR", "DECRBY", "APPEND":
		return s.writeCmdKeyOps(ctx, cmd, args)
	case "RPUSH", "LPUSH", "LPUSHX", "RPUSHX", "LINSERT", "RPOPLPUSH", "BRPOPLPUSH", "LMOVE", "BLMOVE":
		return s.writeCmdListPush(ctx, cmd, args)
	case "LPOP", "RPOP", "LSET", "LREM", "LTRIM":
		return s.writeCmdListPop(ctx, cmd, args)
	case "BLPOP", "BRPOP", "BLMPOP", "BZPOPMAX", "BZPOPMIN":
		return s.writeCmdListBlocking(ctx, cmd, args)
	case "SADD", "SREM", "SMOVE", "SPOP", "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE":
		return s.writeCmdSetType(ctx, cmd, args)
	case "HSET", "HMSET", "HINCRBY", "HINCRBYFLOAT", "HDEL", "HSETNX",
		"HEXPIREAT", "HPEXPIREAT", "HPERSIST", "HGETDEL", "HSETEX":
		return s.writeCmdHash(ctx, cmd, args)
	case "ZADD", "ZINCRBY", "ZREM", "ZREMRANGEBYRANK", "ZREMRANGEBYSCORE", "ZREMRANGEBYLEX":
		return s.writeCmdZSetBasic(ctx, cmd, args)
	case "ZPOPMAX", "ZPOPMIN", "LMPOP", "ZMPOP":
		return s.writeCmdZSetPop(ctx, cmd, args)
	case "GEOADD", "PFADD", "PFMERGE", "SETBIT", "BITOP", "BITFIELD":
		return s.writeCmdGeoBit(ctx, cmd, args)
	case "XADD", "XDEL", "XTRIM":
		return s.writeCmdStreamAdd(ctx, cmd, args)
	case "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE":
		return s.writeCmdZSetStore(ctx, cmd, args)
	case "XACK", "XCLAIM":
		return s.writeCmdStreamAck(ctx, cmd, args)
	case "XREADGROUP", "XGROUP":
		return s.writeCmdStreamGroup(ctx, cmd, args)
	case "ZRANGESTORE":
		return s.writeCmdZRangeStore(ctx, cmd, args)
	case "COPY":
		return s.writeCmdCopy(ctx, cmd, args)
	case "GEOSEARCHSTORE":
		return s.writeCmdGeoSearchStore(ctx, cmd, args)
	case "GEORADIUS":
		return s.writeCmdGeoRadius(ctx, cmd, args)
	case "JSON.SET", "JSON.DEL", "JSON.ARRAPPEND", "JSON.NUMINCRBY", "JSON.NUMMULTBY", "JSON.CLEAR":
		return s.writeCmdJSON(ctx, cmd, args)
	case "TS.CREATE", "TS.ADD", "TS.DEL", "TS.MADD":
		return s.writeCmdTSMeta(ctx, cmd, args)
	case "TS.INCRBY", "TS.CREATERULE", "TS.DELETERULE":
		return s.writeCmdTSIncr(ctx, cmd, args)
	case "XACKDEL", "XDELEX", "XNACK", "XSETID", "XCFGSET":
		return s.writeCmdStreamAckDel(ctx, cmd, args)
	case "BZMPOP", "MOVE", "SWAPDB", "RESTORE", "RESTORE-ASKING", "FLUSHDB", "FLUSHALL":
		return s.writeCmdMisc(ctx, cmd, args)
	case "XAUTOCLAIM":
		return s.writeCmdXAutoClaim(ctx, cmd, args)
	case "SORT":
		return s.writeCmdSort(ctx, cmd, args)
	default:
		// If the command is a numeric value (e.g. ":9" or "9"), it's likely
		// corrupted replication data (truncated / misaligned RESP stream).
		// Skip it with a warning instead of triggering FULLRESYNC, which
		// would cause cascading re-sync storms on the slave.
		if num, err := strconv.Atoi(cmd); err == nil {
			logger.Logger.Warn().Int("cmd_id", num).Str("raw", cmd).
				Msg("收到数字类型的复制命令，跳过（可能数据损坏）")
			return nil
		}
		logger.Logger.Warn().Str("cmd", cmd).
			Msg("收到未处理的复制命令，触发重新同步")
		return fmt.Errorf("unknown replicated command: %s", cmd)
	}
}

// writeCmdSet handles a group of replicated write commands.
func (s *BotreonStore) writeCmdSet(ctx context.Context, cmd string, args [][]byte) error {
	if cmd == "SET" {
		if len(args) >= 3 {
			key := string(args[1])
			value := string(args[2])
			// Parse all options (EX/PX/EXAT/PXAT/NX/XX/GET/KEEPTTL)
			var ttlDuration time.Duration
			var hasExpiry bool
			var immediateExpire bool
			var nx, xx, keepTTL bool
			i := 3
			for i < len(args) {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "EX":
					if i+1 >= len(args) {
						return errors.New("invalid SET EX: missing seconds")
					}
					sec, secErr := strconv.ParseInt(string(args[i+1]), 10, 64)
					if secErr != nil {
						return fmt.Errorf("invalid SET EX seconds %q: %w", args[i+1], secErr)
					}
					ttlDuration = time.Duration(sec) * time.Second
					hasExpiry = true
					i += 2
				case "PX":
					if i+1 >= len(args) {
						return errors.New("invalid SET PX: missing milliseconds")
					}
					ms, msErr := strconv.ParseInt(string(args[i+1]), 10, 64)
					if msErr != nil {
						return fmt.Errorf("invalid SET PX milliseconds %q: %w", args[i+1], msErr)
					}
					ttlDuration = time.Duration(ms) * time.Millisecond
					hasExpiry = true
					i += 2
				case "EXAT":
					if i+1 >= len(args) {
						return errors.New("invalid SET EXAT: missing timestamp")
					}
					ts, tsErr := strconv.ParseInt(string(args[i+1]), 10, 64)
					if tsErr != nil {
						return fmt.Errorf("invalid SET EXAT timestamp %q: %w", args[i+1], tsErr)
					}
					ttlDuration = time.Until(time.Unix(ts, 0))
					if ttlDuration < 0 {
						immediateExpire = true
					} else {
						hasExpiry = true
					}
					i += 2
				case "PXAT":
					if i+1 >= len(args) {
						return errors.New("invalid SET PXAT: missing timestamp")
					}
					ts, tsErr := strconv.ParseInt(string(args[i+1]), 10, 64)
					if tsErr != nil {
						return fmt.Errorf("invalid SET PXAT timestamp %q: %w", args[i+1], tsErr)
					}
					ttlDuration = time.Until(time.UnixMilli(ts))
					if ttlDuration < 0 {
						immediateExpire = true
					} else {
						hasExpiry = true
					}
					i += 2
				case "NX":
					nx = true
					i++
				case "XX":
					xx = true
					i++
				case "GET":
					i++ // return value discarded in replication replay
				case "KEEPTTL":
					keepTTL = true
					i++
				default:
					i++
				}
			}
			// NX/XX condition check
			if nx || xx {
				exists, err := s.Exists(key)
				if err != nil {
					return err
				}
				if nx && exists {
					return nil
				}
				if xx && !exists {
					return nil
				}
			}
			// KEEPTTL: preserve existing TTL
			if keepTTL && !hasExpiry {
				ttl, err := s.TTL(key)
				if err != nil {
					return err
				}
				if ttl > 0 {
					ttlDuration = time.Duration(ttl) * time.Second
					hasExpiry = true
				}
			}
			// SET with optional TTL
			if immediateExpire {
				// Past EXAT/PXAT: master expired this key immediately.
				// Set durably then expire to match master behavior.
				if err := s.Set(key, value); err != nil {
					return err
				}
				_, err := s.ExpireAt(key, 1)
				return err
			}
			if hasExpiry {
				return s.SetWithTTL(key, value, ttlDuration)
			}
			return s.Set(key, value)
		}

	}
	return nil
}

// writeCmdSetVariants handles a group of replicated write commands.
func (s *BotreonStore) writeCmdSetVariants(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "SETEX":
		if len(args) >= 4 {
			key := string(args[1])
			seconds, sErr := strconv.ParseInt(string(args[2]), 10, 64)
			if sErr != nil {
				return fmt.Errorf("invalid SETEX seconds %q: %w", args[2], sErr)
			}
			value := string(args[3])
			return s.SetEX(key, value, int(seconds))
		}

	case "PSETEX":
		if len(args) >= 4 {
			key := string(args[1])
			millis, _ := strconv.ParseInt(string(args[2]), 10, 64)
			value := string(args[3])
			return s.PSETEX(key, value, millis)
		}

	case "SETNX":
		if len(args) >= 3 {
			key := string(args[1])
			value := string(args[2])
			_, err := s.SetNX(key, value)
			return err
		}

	case "GETSET":
		if len(args) >= 3 {
			key := string(args[1])
			value := string(args[2])
			_, err := s.GetSet(key, value)
			return err
		}

	case "MSET":
		if len(args) < 3 || (len(args)-1)%2 != 0 {
			return fmt.Errorf("invalid MSET args: want key value pairs, got %d args", len(args)-1)
		}
		for i := 1; i < len(args); i += 2 {
			if err := s.Set(string(args[i]), string(args[i+1])); err != nil {
				return fmt.Errorf(
					"%s %s: %w",
					cmd,
					string(args[i]),
					err,
				)
			}
		}
		return nil

	case "MSETNX":
		// MSETNX 是条件设置：所有 key 都不存在才设置（与 master 语义一致）
		if len(args) < 3 || (len(args)-1)%2 != 0 {
			return fmt.Errorf("invalid MSETNX args: want key value pairs, got %d args", len(args)-1)
		}
		pairs := make([]string, 0, len(args)-1)
		for i := 1; i < len(args); i++ {
			pairs = append(pairs, string(args[i]))
		}
		_, err := s.MSetNX(pairs...)
		return err

	case "INCRBYFLOAT":
		if len(args) >= 3 {
			key := string(args[1])
			delta, dErr := strconv.ParseFloat(string(args[2]), 64)
			if dErr != nil {
				return fmt.Errorf("invalid INCRBYFLOAT delta %q: %w", args[2], dErr)
			}
			_, err := s.INCRBYFLOAT(key, delta)
			return err
		}

	case "SETRANGE":
		if len(args) >= 4 {
			key := string(args[1])
			offset, oErr := strconv.Atoi(string(args[2]))
			if oErr != nil {
				return fmt.Errorf("invalid SETRANGE offset %q: %w", args[2], oErr)
			}
			value := string(args[3])
			_, err := s.SetRange(key, offset, value)
			return err
		}

	case "GETDEL":
		if len(args) >= 2 {
			key := string(args[1])
			_, gErr := s.Get(key)
			if gErr != nil {
				if isMissingKeyErr(gErr) {
					// 目标 key 不存在：GETDEL 返回 nil，复制命令静默成功（与主站一致）
					return nil
				}
				return gErr
			}
			_, dErr := s.Del(key)
			return dErr
		}

	}
	return nil
}

// writeCmdGetEx handles a group of replicated write commands.
func (s *BotreonStore) writeCmdGetEx(ctx context.Context, cmd string, args [][]byte) error {
	if cmd == "GETEX" {
		if len(args) >= 2 {
			key := string(args[1])
			if len(args) >= 4 {
				switch strings.ToUpper(string(args[2])) {
				case "EX":
					if seconds, pErr := strconv.Atoi(string(args[3])); pErr == nil {
						_, gErr := s.Get(key)
						if gErr != nil {
							if isMissingKeyErr(gErr) {
								return nil
							}
							return gErr
						}
						_, eErr := s.Expire(key, seconds)
						return eErr
					}
					return nil
				case "PX":
					if millis, pErr := strconv.Atoi(string(args[3])); pErr == nil {
						_, gErr := s.Get(key)
						if gErr != nil {
							if isMissingKeyErr(gErr) {
								return nil
							}
							return gErr
						}
						_, eErr := s.PExpire(key, int64(millis))
						return eErr
					}
					return nil
				case "EXAT":
					if ts, pErr := strconv.ParseInt(string(args[3]), 10, 64); pErr == nil {
						_, gErr := s.Get(key)
						if gErr != nil {
							if isMissingKeyErr(gErr) {
								return nil
							}
							return gErr
						}
						_, eErr := s.ExpireAt(key, ts)
						return eErr
					}
					return nil
				case "PXAT":
					if ts, pErr := strconv.ParseInt(string(args[3]), 10, 64); pErr == nil {
						_, gErr := s.Get(key)
						if gErr != nil {
							if isMissingKeyErr(gErr) {
								return nil
							}
							return gErr
						}
						_, eErr := s.PExpireAt(key, ts)
						return eErr
					}
					return nil
				}
			}
			if len(args) >= 3 && strings.EqualFold(string(args[2]), "PERSIST") {
				_, gErr := s.Get(key)
				if gErr != nil {
					if isMissingKeyErr(gErr) {
						return nil
					}
					return gErr
				}
				_, pErr := s.Persist(key)
				return pErr
			}
			// No option: just a GET
			_, gErr := s.Get(key)
			if gErr != nil {
				if isMissingKeyErr(gErr) {
					return nil
				}
				return gErr
			}
		}

	}
	return nil
}

// writeCmdKeyOps handles a group of replicated write commands.
func (s *BotreonStore) writeCmdKeyOps(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "DEL", "UNLINK":
		if len(args) >= 2 {
			for i := 1; i < len(args); i++ {
				if _, err := s.Del(string(args[i])); err != nil {
					return fmt.Errorf(
						"%s %s: %w",
						cmd,
						string(args[i]),
						err,
					)
				}
			}
			return nil
		}

	case "EXPIRE":
		if len(args) >= 3 {
			key := string(args[1])
			seconds, _ := strconv.Atoi(string(args[2]))
			_, err := s.Expire(key, seconds)
			return err
		}

	case "EXPIREAT":
		if len(args) >= 3 {
			key := string(args[1])
			timestamp, _ := strconv.ParseInt(string(args[2]), 10, 64)
			_, err := s.ExpireAt(key, timestamp)
			return err
		}

	case "PEXPIRE":
		if len(args) >= 3 {
			key := string(args[1])
			millis, _ := strconv.ParseInt(string(args[2]), 10, 64)
			_, err := s.PExpire(key, millis)
			return err
		}

	case "PEXPIREAT":
		if len(args) >= 3 {
			key := string(args[1])
			millis, _ := strconv.ParseInt(string(args[2]), 10, 64)
			_, err := s.PExpireAt(key, millis)
			return err
		}

	case "PERSIST":
		if len(args) >= 2 {
			key := string(args[1])
			_, err := s.Persist(key)
			return err
		}

	case "RENAME":
		if len(args) >= 3 {
			key := string(args[1])
			newKey := string(args[2])
			return s.Rename(key, newKey)
		}

	case "RENAMENX":
		if len(args) >= 3 {
			key := string(args[1])
			newKey := string(args[2])
			_, err := s.RenameNX(key, newKey)
			return err
		}

	case "INCR", "INCRBY":
		if len(args) >= 2 {
			key := string(args[1])
			var delta int64 = 1
			if cmd == "INCRBY" && len(args) >= 3 {
				if d, err := strconv.ParseInt(string(args[2]), 10, 64); err == nil {
					delta = d
				}
			}
			_, err := s.INCRBY(key, delta)
			return err
		}

	case "DECR", "DECRBY":
		if len(args) >= 2 {
			key := string(args[1])
			var delta int64 = 1
			if cmd == "DECRBY" && len(args) >= 3 {
				if d, err := strconv.ParseInt(string(args[2]), 10, 64); err == nil {
					delta = d
				}
			}
			_, err := s.DECRBY(key, delta)
			return err
		}

	case "APPEND":
		if len(args) < 3 {
			return fmt.Errorf("invalid APPEND args: want key value, got %d args", len(args)-1)
		}
		key := string(args[1])
		value := string(args[2])
		_, err := s.APPEND(key, value)
		return err

	}
	return nil
}

// writeCmdListPush handles a group of replicated write commands.
func (s *BotreonStore) writeCmdListPush(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "RPUSH":
		if len(args) < 3 {
			return fmt.Errorf("invalid RPUSH args: want key values, got %d args", len(args)-1)
		}
		key := string(args[1])
		for i := 2; i < len(args); i++ {
			if _, err := s.RPush(key, string(args[i])); err != nil {
				return fmt.Errorf("RPUSH %s: %w", key, err)
			}
		}
		return nil

	case "LPUSH":
		if len(args) < 3 {
			return fmt.Errorf("invalid LPUSH args: want key values, got %d args", len(args)-1)
		}
		key := string(args[1])
		for i := 2; i < len(args); i++ {
			if _, err := s.LPush(key, string(args[i])); err != nil {
				return fmt.Errorf("LPUSH %s: %w", key, err)
			}
		}
		return nil

	case "LPUSHX":
		if len(args) >= 3 {
			key := string(args[1])
			for i := 2; i < len(args); i++ {
				if _, err := s.LPUSHX(key, string(args[i])); err != nil {
					return fmt.Errorf("LPUSHX %s: %w", key, err)
				}
			}
			return nil
		}

	case "RPUSHX":
		if len(args) >= 3 {
			key := string(args[1])
			for i := 2; i < len(args); i++ {
				if _, err := s.RPUSHX(key, string(args[i])); err != nil {
					return fmt.Errorf("RPUSHX %s: %w", key, err)
				}
			}
			return nil
		}

	case "LINSERT":
		if len(args) >= 5 {
			key := string(args[1])
			where := string(args[2])
			pivot := string(args[3])
			value := string(args[4])
			_, err := s.LInsert(
				key,
				where,
				pivot,
				value,
			)
			return err
		}

	case "RPOPLPUSH", "BRPOPLPUSH":
		if len(args) >= 3 {
			source := string(args[1])
			dest := string(args[2])
			_, _, err := s.RPopLPush(source, dest)
			return err
		}

	case "LMOVE", "BLMOVE":
		if len(args) >= 5 {
			_, _, err := s.LMove(
				string(args[1]),
				string(args[2]),
				string(args[3]),
				string(args[4]),
			)
			return err
		}

	}
	return nil
}

// writeCmdListPop handles a group of replicated write commands.
func (s *BotreonStore) writeCmdListPop(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "LPOP":
		if len(args) >= 2 {
			key := string(args[1])
			if len(args) >= 3 {
				count, cErr := strconv.ParseInt(string(args[2]), 10, 64)
				if cErr != nil {
					return fmt.Errorf("invalid LPOP count %q: %w", args[2], cErr)
				}
				_, err := s.LPopCount(key, count)
				return err
			}
			_, _, err := s.LPop(key)
			return err
		}

	case "RPOP":
		if len(args) >= 2 {
			key := string(args[1])
			if len(args) >= 3 {
				count, cErr := strconv.ParseInt(string(args[2]), 10, 64)
				if cErr != nil {
					return fmt.Errorf("invalid RPOP count %q: %w", args[2], cErr)
				}
				_, err := s.RPopCount(key, count)
				return err
			}
			_, _, err := s.RPop(key)
			return err
		}

	case "LSET":
		if len(args) >= 4 {
			key := string(args[1])
			index, iErr := strconv.ParseInt(string(args[2]), 10, 64)
			if iErr != nil {
				return fmt.Errorf("invalid LSET index %q: %w", args[2], iErr)
			}
			return s.LSet(key, index, string(args[3]))
		}

	case "LREM":
		if len(args) >= 4 {
			key := string(args[1])
			count, cErr := strconv.ParseInt(string(args[2]), 10, 64)
			if cErr != nil {
				return fmt.Errorf("invalid LREM count %q: %w", args[2], cErr)
			}
			_, err := s.LRem(key, count, string(args[3]))
			return err
		}

	case "LTRIM":
		if len(args) >= 4 {
			key := string(args[1])
			start, sErr := strconv.ParseInt(string(args[2]), 10, 64)
			if sErr != nil {
				return fmt.Errorf("invalid LTRIM start %q: %w", args[2], sErr)
			}
			stop, eErr := strconv.ParseInt(string(args[3]), 10, 64)
			if eErr != nil {
				return fmt.Errorf("invalid LTRIM stop %q: %w", args[3], eErr)
			}
			return s.LTrim(key, start, stop)
		}

	}
	return nil
}

// writeCmdListBlocking handles a group of replicated write commands.
func (s *BotreonStore) writeCmdListBlocking(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	// BLPOP/BRPOP in replication are non-blocking equivalents.
	// Master already resolved the blocking pop; replica just pops from
	// the first key that has elements, mirroring the master's key order.
	case "BLPOP":
		if len(args) >= 3 {
			for i := 1; i < len(args)-1; i++ {
				key := string(args[i])
				_, ok, err := s.LPop(key)
				if err != nil {
					return fmt.Errorf("BLPOP %s: %w", key, err)
				}
				if ok {
					return nil
				}
			}
			return nil
		}

	case "BRPOP":
		if len(args) >= 3 {
			for i := 1; i < len(args)-1; i++ {
				key := string(args[i])
				_, ok, err := s.RPop(key)
				if err != nil {
					return fmt.Errorf("BRPOP %s: %w", key, err)
				}
				if ok {
					return nil
				}
			}
			return nil
		}

	case "BLMPOP":
		// Non-blocking equivalent: args = BLMPOP timeout numkeys key... LEFT|RIGHT [COUNT n]
		if len(args) >= 4 {
			numKeys, err := strconv.Atoi(string(args[2]))
			if err != nil || numKeys < 1 || 3+numKeys > len(args) {
				return errors.New("BLMPOP: invalid numkeys")
			}
			fromLeft := !strings.EqualFold(string(args[3+numKeys]), "RIGHT")
			count := 1
			if len(args) >= 5+numKeys && strings.EqualFold(string(args[4+numKeys]), "COUNT") && len(args) >= 6+numKeys {
				if c, err := strconv.Atoi(string(args[5+numKeys])); err == nil && c > 0 {
					count = c
				}
			}
			for i := 3; i < 3+numKeys; i++ {
				key := string(args[i])
				popped := 0
				for range count {
					var ok bool
					var popErr error
					if fromLeft {
						_, ok, popErr = s.LPop(key)
					} else {
						_, ok, popErr = s.RPop(key)
					}
					if popErr != nil {
						return fmt.Errorf("BLMPOP %s: %w", key, popErr)
					}
					if !ok {
						break
					}
					popped++
				}
				if popped > 0 {
					return nil
				}
			}
			return nil
		}

	case "BZPOPMAX":
		if len(args) >= 2 {
			for i := 1; i < len(args)-1; i++ {
				key := string(args[i])
				members, err := s.ZPopMax(key, 1)
				if err != nil {
					return fmt.Errorf("BZPOPMAX %s: %w", key, err)
				}
				if len(members) > 0 {
					return nil
				}
			}
			return nil
		}

	case "BZPOPMIN":
		if len(args) >= 2 {
			for i := 1; i < len(args)-1; i++ {
				key := string(args[i])
				members, err := s.ZPopMin(key, 1)
				if err != nil {
					return fmt.Errorf("BZPOPMIN %s: %w", key, err)
				}
				if len(members) > 0 {
					return nil
				}
			}
			return nil
		}

	}
	return nil
}

// writeCmdSetType handles a group of replicated write commands.
func (s *BotreonStore) writeCmdSetType(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "SADD":
		if len(args) >= 3 {
			key := string(args[1])
			for i := 2; i < len(args); i++ {
				if _, err := s.SAdd(key, string(args[i])); err != nil {
					return fmt.Errorf("SADD %s: %w", key, err)
				}
			}
			return nil
		}

	case "SREM":
		if len(args) >= 3 {
			key := string(args[1])
			for i := 2; i < len(args); i++ {
				if _, err := s.SRem(key, string(args[i])); err != nil {
					return fmt.Errorf("SREM %s: %w", key, err)
				}
			}
			return nil
		}

	case "SMOVE":
		if len(args) >= 4 {
			src := string(args[1])
			dst := string(args[2])
			member := string(args[3])
			_, err := s.SMove(src, dst, member)
			return err
		}

	case "SPOP":
		if len(args) >= 2 {
			key := string(args[1])
			if len(args) >= 3 {
				count, err := strconv.Atoi(string(args[2]))
				if err != nil {
					return err
				}
				_, err = s.SPopN(key, count)
				return err
			}
			_, err := s.SPop(key)
			return err
		}

	case "SINTERSTORE":
		if len(args) >= 3 {
			dest := string(args[1])
			keys := make([]string, len(args)-2)
			for i := 2; i < len(args); i++ {
				keys[i-2] = string(args[i])
			}
			_, err := s.SInterStore(dest, keys...)
			return err
		}

	case "SUNIONSTORE":
		if len(args) >= 3 {
			dest := string(args[1])
			keys := make([]string, len(args)-2)
			for i := 2; i < len(args); i++ {
				keys[i-2] = string(args[i])
			}
			_, err := s.SUnionStore(dest, keys...)
			return err
		}

	case "SDIFFSTORE":
		if len(args) >= 3 {
			dest := string(args[1])
			keys := make([]string, len(args)-2)
			for i := 2; i < len(args); i++ {
				keys[i-2] = string(args[i])
			}
			_, err := s.SDiffStore(dest, keys...)
			return err
		}

	}
	return nil
}

// writeCmdHash handles a group of replicated write commands.
func (s *BotreonStore) writeCmdHash(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "HSET", "HMSET":
		if len(args) >= 4 {
			key := string(args[1])
			pairs := make([]HashPair, 0, (len(args)-2)/2)
			for i := 2; i+1 < len(args); i += 2 {
				pairs = append(pairs, HashPair{Field: string(args[i]), Value: string(args[i+1])})
			}
			if _, err := s.HSetMulti(key, pairs); err != nil {
				return fmt.Errorf("%s %s: %w", cmd, key, err)
			}
			return nil
		}

	case "HINCRBY":
		if len(args) >= 4 {
			key := string(args[1])
			field := string(args[2])
			if delta, err := strconv.ParseInt(string(args[3]), 10, 64); err == nil {
				_, err := s.HIncrBy(key, field, delta)
				return err
			}
			return nil
		}

	case "HINCRBYFLOAT":
		if len(args) >= 4 {
			key := string(args[1])
			field := string(args[2])
			_, err := s.HIncrByFloat(key, field, string(args[3]))
			return err
		}

	case "HDEL":
		if len(args) >= 3 {
			key := string(args[1])
			fields := make([]string, 0, len(args)-2)
			for i := 2; i < len(args); i++ {
				fields = append(fields, string(args[i]))
			}
			_, err := s.HDel(key, fields...)
			return err
		}

	case "HSETNX":
		if len(args) >= 4 {
			key := string(args[1])
			field := string(args[2])
			value := string(args[3])
			_, err := s.HSetNX(key, field, value)
			return err
		}

	case "HEXPIREAT":
		// HEXPIREAT key <when> [NX|XX|GT|LT] FIELDS n f...
		if len(args) >= 5 {
			key := string(args[1])
			when, err := strconv.ParseInt(string(args[2]), 10, 64)
			if err != nil {
				return nil
			}
			idx := 3
			cond := HashExpireCondNone
			if idx < len(args) {
				switch strings.ToUpper(string(args[idx])) {
				case "NX":
					cond = HashExpireCondNX
				case "XX":
					cond = HashExpireCondXX
				case "GT":
					cond = HashExpireCondGT
				case "LT":
					cond = HashExpireCondLT
				default:
					cond = HashExpireCondNone
				}
				if cond != HashExpireCondNone {
					idx++
				}
			}
			if idx+2 < len(args) && strings.ToUpper(string(args[idx])) == "FIELDS" {
				fields := args[idx+2:]
				_, err := s.HExpireAt(key, when, cond, toStringSlice(fields))
				return err
			}
			return nil
		}

	case "HPEXPIREAT":
		// HPEXPIREAT key <when-ms> [NX|XX|GT|LT] FIELDS n f...
		if len(args) >= 5 {
			key := string(args[1])
			whenMs, err := strconv.ParseInt(string(args[2]), 10, 64)
			if err != nil {
				return nil
			}
			when := msToSecCeil(whenMs)
			idx := 3
			cond := HashExpireCondNone
			if idx < len(args) {
				switch strings.ToUpper(string(args[idx])) {
				case "NX":
					cond = HashExpireCondNX
				case "XX":
					cond = HashExpireCondXX
				case "GT":
					cond = HashExpireCondGT
				case "LT":
					cond = HashExpireCondLT
				default:
					cond = HashExpireCondNone
				}
				if cond != HashExpireCondNone {
					idx++
				}
			}
			if idx+2 < len(args) && strings.ToUpper(string(args[idx])) == "FIELDS" {
				fields := args[idx+2:]
				_, err := s.HExpireAt(key, when, cond, toStringSlice(fields))
				return err
			}
			return nil
		}

	case "HPERSIST":
		// HPERSIST key FIELDS n f...
		if len(args) >= 4 && strings.ToUpper(string(args[2])) == "FIELDS" && len(args) >= 4 {
			key := string(args[1])
			fields := args[4:]
			_, err := s.HPersist(key, toStringSlice(fields))
			return err
		}

	case "HGETDEL":
		// HGETDEL key FIELDS n f...
		if len(args) >= 4 && strings.ToUpper(string(args[2])) == "FIELDS" {
			key := string(args[1])
			fields := args[4:]
			_, err := s.HGetDel(key, toStringSlice(fields))
			return err
		}

	case "HSETEX":
		// HSETEX key [EXAT <sec>|KEEPTTL] FIELDS n f v...
		if len(args) >= 5 {
			key := string(args[1])
			opts := HSetExOptions{}
			idx := 2
			if idx+1 < len(args) {
				switch strings.ToUpper(string(args[idx])) {
				case "EXAT":
					when, err := strconv.ParseInt(string(args[idx+1]), 10, 64)
					if err == nil {
						opts.ExpirySet = true
						opts.WhenUnixSec = when
					}
					idx += 2
				case "KEEPTTL":
					opts.KeepTTL = true
					idx++
				}
			}
			if idx+2 < len(args) && strings.ToUpper(string(args[idx])) == "FIELDS" {
				flat := args[idx+2:]
				pairs := make([]HashPair, 0, len(flat)/2)
				for i := 0; i+1 < len(flat); i += 2 {
					pairs = append(pairs, HashPair{Field: string(flat[i]), Value: string(flat[i+1])})
				}
				_, err := s.HSetEx(key, opts, pairs)
				return err
			}
			return nil
		}

	}
	return nil
}

// writeCmdZSetBasic handles a group of replicated write commands.
func (s *BotreonStore) writeCmdZSetBasic(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "ZADD":
		if len(args) >= 4 {
			key := string(args[1])
			var opts ZAddOptions
			i := 2
			// Parse options: NX XX GT LT CH INCR
		parseZAddOpts:
			for i < len(args)-1 {
				switch strings.ToUpper(string(args[i])) {
				case "NX":
					opts.NX = true
					i++
				case "XX":
					opts.XX = true
					i++
				case "GT":
					opts.GT = true
					i++
				case "LT":
					opts.LT = true
					i++
				case "CH":
					opts.CH = true
					i++
				case "INCR":
					opts.INCR = true
					i++
				default:
					break parseZAddOpts
				}
			}
			members := make([]ZSetMember, 0, (len(args)-i)/2)
			for ; i+1 < len(args); i += 2 {
				if score, err := strconv.ParseFloat(string(args[i]), 64); err == nil {
					members = append(members, ZSetMember{
						Member: string(args[i+1]),
						Score:  score,
					})
				}
			}
			if len(members) > 0 {
				_, err := s.ZAddWithOptions(key, opts, members)
				return err
			}
			return nil
		}

	case "ZINCRBY":
		if len(args) >= 4 {
			key := string(args[1])
			// 解析失败必须报错（而非 return nil 静默丢弃——lost 家族根因——
			// TODO §7）：参数形状与权威序（key increment member——
			// zset_commands.go:981）不一致的帧（含旧序已落盘帧）触发重连/重建
			// 而非静默少 apply 一条。
			delta, err := strconv.ParseFloat(string(args[2]), 64)
			if err != nil {
				return fmt.Errorf(
					"ZINCRBY %s: invalid increment %q: %w",
					key,
					args[2],
					err,
				)
			}
			member := string(args[3])
			_, err = s.ZIncrBy(key, member, delta)
			return err
		}
		return errors.New("ZINCRBY: missing args")

	case "ZREM":
		if len(args) >= 3 {
			key := string(args[1])
			for i := 2; i < len(args); i++ {
				if _, err := s.ZRem(key, string(args[i])); err != nil {
					return fmt.Errorf("ZREM %s: %w", key, err)
				}
			}
			return nil
		}

	case "ZREMRANGEBYRANK":
		if len(args) >= 4 {
			key := string(args[1])
			start, _ := strconv.ParseInt(string(args[2]), 10, 64)
			stop, _ := strconv.ParseInt(string(args[3]), 10, 64)
			_, err := s.ZRemRangeByRank(key, start, stop)
			return err
		}

	case "ZREMRANGEBYSCORE":
		if len(args) >= 4 {
			key := string(args[1])
			min, _ := strconv.ParseFloat(string(args[2]), 64)
			max, _ := strconv.ParseFloat(string(args[3]), 64)
			_, err := s.ZRemRangeByScore(ZRemRangeByScoreOptions{
				ZSetName:     key,
				MinScore:     min,
				MaxScore:     max,
				MinExclusive: false,
				MaxExclusive: false,
			})
			return err
		}

	case "ZREMRANGEBYLEX":
		if len(args) >= 4 {
			key := string(args[1])
			min := string(args[2])
			max := string(args[3])
			_, err := s.ZRemRangeByLex(key, min, max)
			return err
		}

	}
	return nil
}

// writeCmdZSetPop handles a group of replicated write commands.
func (s *BotreonStore) writeCmdZSetPop(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "ZPOPMAX":
		if len(args) >= 2 {
			key := string(args[1])
			count := 1
			if len(args) >= 3 {
				if c, err := strconv.Atoi(string(args[2])); err == nil && c > 0 {
					count = c
				}
			}
			_, err := s.ZPopMax(key, count)
			return err
		}

	case "ZPOPMIN":
		if len(args) >= 2 {
			key := string(args[1])
			count := 1
			if len(args) >= 3 {
				if c, err := strconv.Atoi(string(args[2])); err == nil && c > 0 {
					count = c
				}
			}
			_, err := s.ZPopMin(key, count)
			return err
		}

	case "LMPOP":
		if len(args) < 4 {
			return fmt.Errorf("invalid LMPOP args: want numkeys key... dir [COUNT n], got %d args", len(args)-1)
		}
		numKeys, kErr := strconv.Atoi(string(args[1]))
		if kErr != nil || numKeys < 1 || 2+numKeys > len(args) {
			return fmt.Errorf("invalid LMPOP numkeys %q", args[1])
		}
		keys := make([]string, numKeys)
		for i := range numKeys {
			keys[i] = string(args[2+i])
		}
		modifier := strings.ToUpper(string(args[2+numKeys]))
		if modifier != "LEFT" && modifier != "RIGHT" {
			return nil
		}
		count := 1
		if len(args) >= 4+numKeys && strings.EqualFold(string(args[3+numKeys]), "COUNT") {
			if c, cErr := strconv.Atoi(string(args[4+numKeys])); cErr == nil && c > 0 {
				count = c
			}
		}
		_, _, err := s.LMPop(keys, modifier, count)
		return err

	case "ZMPOP":
		if len(args) < 4 {
			return fmt.Errorf("invalid ZMPOP args: want numkeys key... dir [COUNT n], got %d args", len(args)-1)
		}
		numKeys, kErr := strconv.Atoi(string(args[1]))
		if kErr != nil || numKeys < 1 || 2+numKeys > len(args) {
			return fmt.Errorf("invalid ZMPOP numkeys %q", args[1])
		}
		keys := make([]string, numKeys)
		for i := range numKeys {
			keys[i] = string(args[2+i])
		}
		modifier := strings.ToUpper(string(args[2+numKeys]))
		if modifier != "MIN" && modifier != "MAX" {
			return nil
		}
		count := 1
		if len(args) >= 4+numKeys && strings.EqualFold(string(args[3+numKeys]), "COUNT") {
			if c, cErr := strconv.Atoi(string(args[4+numKeys])); cErr == nil && c > 0 {
				count = c
			}
		}
		_, _, err := s.ZMPop(keys, modifier, count)
		return err

	}
	return nil
}

// writeCmdGeoBit handles a group of replicated write commands.
func (s *BotreonStore) writeCmdGeoBit(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "GEOADD":
		if len(args) >= 5 {
			key := string(args[1])
			var gOpts GeoAddOptions
			i := 2
			// 跳过 NX/XX/CH 选项（选项不能当 lon/lat 解析）
		parseGeoOpts:
			for i < len(args)-2 {
				switch strings.ToUpper(string(args[i])) {
				case "NX":
					gOpts.NX = true
					i++
				case "XX":
					gOpts.XX = true
					i++
				case "CH":
					gOpts.CH = true
					i++
				default:
					break parseGeoOpts
				}
			}
			if gOpts.NX && gOpts.XX {
				return errors.New("ERR XX and NX options at the same time are not compatible")
			}
			members := make([]GeoMember, 0, (len(args)-i)/3)
			for ; i+2 < len(args); i += 3 {
				lon, _ := strconv.ParseFloat(string(args[i]), 64)
				lat, _ := strconv.ParseFloat(string(args[i+1]), 64)
				members = append(members, GeoMember{
					Member: string(args[i+2]),
					Lon:    lon,
					Lat:    lat,
				})
			}
			_, err := s.GeoAddWithOptions(key, gOpts, members)
			return err
		}

	case "PFADD":
		if len(args) >= 2 {
			key := string(args[1])
			elements := make([]string, 0, len(args)-2)
			for i := 2; i < len(args); i++ {
				elements = append(elements, string(args[i]))
			}
			_, err := s.PFAdd(key, elements...)
			return err
		}

	case "PFMERGE":
		if len(args) >= 3 {
			destKey := string(args[1])
			sourceKeys := make([]string, 0, len(args)-2)
			for i := 2; i < len(args); i++ {
				sourceKeys = append(sourceKeys, string(args[i]))
			}
			err := s.PFMerge(destKey, sourceKeys...)
			return err
		}

	case "SETBIT":
		if len(args) >= 4 {
			key := string(args[1])
			offset, oErr := strconv.Atoi(string(args[2]))
			if oErr != nil {
				return fmt.Errorf("invalid SETBIT offset %q: %w", args[2], oErr)
			}
			bit, bErr := strconv.Atoi(string(args[3]))
			if bErr != nil {
				return fmt.Errorf("invalid SETBIT bit %q: %w", args[3], bErr)
			}
			_, err := s.SetBit(key, offset, bit)
			return err
		}

	case "BITOP":
		if len(args) >= 4 {
			op := strings.ToUpper(string(args[1]))
			destKey := string(args[2])
			keys := make([]string, len(args)-3)
			for i := 3; i < len(args); i++ {
				keys[i-3] = string(args[i])
			}
			_, err := s.BitOp(op, destKey, keys...)
			return err
		}

	case "BITFIELD":
		if len(args) >= 3 {
			key := string(args[1])
			operations := make([]string, 0, len(args)-2)
			for i := 2; i < len(args); i++ {
				operations = append(operations, string(args[i]))
			}
			_, err := s.BitField(key, operations)
			return err
		}

	}
	return nil
}

// writeCmdStreamAdd handles a group of replicated write commands.
func (s *BotreonStore) writeCmdStreamAdd(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "XADD":
		if len(args) >= 4 {
			key := string(args[1])
			var opts StreamXAddOptions
			i := 2
			// 跳过 MAXLEN/MINID/NOMKSTREAM 选项（master 端裁剪语义需同步，
			// 且选项不能被误当 field/value 写入）
		parseXAddOpts:
			for i < len(args)-2 {
				switch strings.ToUpper(string(args[i])) {
				case "MAXLEN":
					if v, parseErr := strconv.ParseInt(string(args[i+1]), 10, 64); parseErr == nil {
						opts.MaxLen = v
					}
					i += 2
				case "MINID":
					opts.MinID = string(args[i+1])
					i += 2
				case "NOMKSTREAM":
					opts.NoMkStream = true
					i++
				default:
					break parseXAddOpts
				}
			}
			id := string(args[i])
			i++
			fields := make(map[string]string)
			for ; i+1 < len(args); i += 2 {
				fields[string(args[i])] = string(args[i+1])
			}
			_, err := s.XAdd(
				key,
				opts,
				id,
				fields,
			)
			return err
		}

	case "XDEL":
		if len(args) >= 3 {
			key := string(args[1])
			ids := make([]string, len(args)-2)
			for i := 2; i < len(args); i++ {
				ids[i-2] = string(args[i])
			}
			_, err := s.XDel(key, ids...)
			return err
		}

	case "XTRIM":
		if len(args) >= 3 {
			key := string(args[1])
			var maxLen int64
			var minID string
			i := 2
			for i < len(args) {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "MAXLEN":
					if i+1 < len(args) {
						next := strings.ToUpper(string(args[i+1]))
						if next == "~" {
							if i+2 < len(args) {
								maxLen, _ = strconv.ParseInt(string(args[i+2]), 10, 64)
							}
							i += 3
						} else {
							maxLen, _ = strconv.ParseInt(string(args[i+1]), 10, 64)
							i += 2
						}
					} else {
						i++
					}
				case "MINID":
					if i+1 < len(args) {
						minID = string(args[i+1])
						i += 2
					} else {
						i++
					}
				case "~":
					if i+1 < len(args) {
						maxLen, _ = strconv.ParseInt(string(args[i+1]), 10, 64)
						i += 2
					} else {
						i++
					}
				default:
					maxLen, _ = strconv.ParseInt(string(args[i]), 10, 64)
					i++
				}
			}
			_, err := s.XTrim(key, maxLen, minID)
			return err
		}

	}
	return nil
}

// writeCmdZSetStore handles a group of replicated write commands.
func (s *BotreonStore) writeCmdZSetStore(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "ZUNIONSTORE":
		if len(args) >= 4 {
			destination := string(args[1])
			numKeys, nErr := strconv.Atoi(string(args[2]))
			if nErr != nil || numKeys < 1 || 3+numKeys > len(args) {
				return fmt.Errorf(
					"invalid ZUNIONSTORE numkeys %q: parsed=%d args=%d",
					args[2],
					numKeys,
					len(args),
				)
			}
			keys := make([]string, numKeys)
			for i := range numKeys {
				keys[i] = string(args[3+i])
			}
			weights := []float64{}
			aggregate := "SUM"
			idx := 3 + numKeys
			for idx < len(args) {
				opt := strings.ToUpper(string(args[idx]))
				switch opt {
				case "WEIGHTS":
					if idx+numKeys >= len(args) {
						return fmt.Errorf("invalid ZUNIONSTORE WEIGHTS: need %d weights, args end at %d", numKeys, len(args))
					}
					weights = make([]float64, numKeys)
					for j := range numKeys {
						w, wErr := strconv.ParseFloat(string(args[idx+1+j]), 64)
						if wErr != nil {
							return fmt.Errorf("invalid ZUNIONSTORE weight %q: %w", args[idx+1+j], wErr)
						}
						weights[j] = w
					}
					idx += 1 + numKeys
				case "AGGREGATE":
					if idx+1 >= len(args) {
						return errors.New("invalid ZUNIONSTORE AGGREGATE: missing mode")
					}
					aggregate = strings.ToUpper(string(args[idx+1]))
					idx += 2
				default:
					idx++
				}
			}
			_, err := s.ZUnionStore(
				destination,
				keys,
				weights,
				aggregate,
			)
			return err
		}

	case "ZINTERSTORE":
		if len(args) >= 4 {
			destination := string(args[1])
			numKeys, nErr := strconv.Atoi(string(args[2]))
			if nErr != nil || numKeys < 1 || 3+numKeys > len(args) {
				return fmt.Errorf(
					"invalid ZINTERSTORE numkeys %q: parsed=%d args=%d",
					args[2],
					numKeys,
					len(args),
				)
			}
			keys := make([]string, numKeys)
			for i := range numKeys {
				keys[i] = string(args[3+i])
			}
			weights := []float64{}
			aggregate := "SUM"
			idx := 3 + numKeys
			for idx < len(args) {
				opt := strings.ToUpper(string(args[idx]))
				switch opt {
				case "WEIGHTS":
					if idx+numKeys >= len(args) {
						return fmt.Errorf("invalid ZINTERSTORE WEIGHTS: need %d weights, args end at %d", numKeys, len(args))
					}
					weights = make([]float64, numKeys)
					for j := range numKeys {
						w, wErr := strconv.ParseFloat(string(args[idx+1+j]), 64)
						if wErr != nil {
							return fmt.Errorf("invalid ZINTERSTORE weight %q: %w", args[idx+1+j], wErr)
						}
						weights[j] = w
					}
					idx += 1 + numKeys
				case "AGGREGATE":
					if idx+1 >= len(args) {
						return errors.New("invalid ZINTERSTORE AGGREGATE: missing mode")
					}
					aggregate = strings.ToUpper(string(args[idx+1]))
					idx += 2
				default:
					idx++
				}
			}
			_, err := s.ZInterStore(
				destination,
				keys,
				weights,
				aggregate,
			)
			return err
		}

	case "ZDIFFSTORE":
		if len(args) >= 4 {
			destination := string(args[1])
			numKeys, nErr := strconv.Atoi(string(args[2]))
			if nErr != nil || numKeys < 1 || 3+numKeys > len(args) {
				return nil
			}
			keys := make([]string, numKeys)
			for i := range numKeys {
				keys[i] = string(args[3+i])
			}
			_, err := s.ZDiffStore(destination, keys)
			return err
		}

	}
	return nil
}

// writeCmdStreamAck handles a group of replicated write commands.
func (s *BotreonStore) writeCmdStreamAck(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "XACK":
		if len(args) >= 4 {
			key := string(args[1])
			group := string(args[2])
			ids := make([]string, 0, len(args)-3)
			for i := 3; i < len(args); i++ {
				ids = append(ids, string(args[i]))
			}
			_, err := s.XAck(key, group, ids...)
			return err
		}

	case "XCLAIM":
		if len(args) >= 6 {
			key := string(args[1])
			group := string(args[2])
			consumer := string(args[3])
			minIdleTime, mErr := strconv.ParseInt(string(args[4]), 10, 64)
			if mErr != nil {
				return fmt.Errorf("invalid XCLAIM min-idle %q: %w", args[4], mErr)
			}
			var opts XClaimOptions
			opts.MinIdleTime = minIdleTime
			ids := make([]string, 0, len(args)-5)
			for i := 5; i < len(args); i++ {
				tok := strings.ToUpper(string(args[i]))
				switch tok {
				case "JUSTID":
					// JUSTID affects response format only, not store behavior
				case "FORCE":
					opts.Force = true
				case "IDLE":
					if i+1 < len(args) {
						if v, pErr := strconv.ParseInt(string(args[i+1]), 10, 64); pErr == nil {
							opts.IdleMS = v
						}
						i++
					}
				case "TIME":
					if i+1 < len(args) {
						if v, pErr := strconv.ParseInt(string(args[i+1]), 10, 64); pErr == nil {
							opts.TimeMS = v
						}
						i++
					}
				case "RETRYCOUNT":
					if i+1 < len(args) {
						if v, pErr := strconv.ParseInt(string(args[i+1]), 10, 64); pErr == nil {
							opts.RetryCount = v
						}
						i++
					}
				case "LASTID":
					if i+1 < len(args) {
						opts.LastID = string(args[i+1])
						i++
					}
				default:
					ids = append(ids, string(args[i]))
				}
			}
			if len(ids) == 0 {
				return nil
			}
			_, err := s.XClaim(
				key,
				group,
				consumer,
				opts,
				ids...,
			)
			return err
		}

	}
	return nil
}

// writeCmdStreamGroup handles a group of replicated write commands.
func (s *BotreonStore) writeCmdStreamGroup(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "XREADGROUP":
		// Replicate PEL / LastDeliveredID mutations from consumer reads.
		// Format: XREADGROUP [COUNT n] [BLOCK ms] GROUP group consumer STREAMS key [key ...] id [id ...]
		var count int64
		var group, consumer string
		noAck := false
		i := 1
		for i < len(args) {
			tok := strings.ToUpper(string(args[i]))
			switch tok {
			case "COUNT":
				if i+1 >= len(args) {
					return errors.New("invalid XREADGROUP COUNT: missing count")
				}
				var cErr error
				count, cErr = strconv.ParseInt(string(args[i+1]), 10, 64)
				if cErr != nil {
					return fmt.Errorf("invalid XREADGROUP COUNT %q: %w", args[i+1], cErr)
				}
				i += 2
			case "BLOCK":
				// Non-blocking apply on replica
				if i+1 >= len(args) {
					return nil
				}
				i += 2
			case "NOACK":
				// NOACK：读取后立即确认，消息不留在 PEL（与 master 一致）
				noAck = true
				i++
			case "GROUP":
				if i+2 >= len(args) {
					return nil
				}
				group = string(args[i+1])
				consumer = string(args[i+2])
				i += 3
			case "STREAMS":
				i++
				remaining := len(args) - i
				if remaining < 2 || remaining%2 != 0 {
					return nil
				}
				numStreams := remaining / 2
				keys := make([]string, numStreams)
				for j := range numStreams {
					keys[j] = string(args[i+j])
				}
				// IDs (including ">") are ignored for delivery cursor — store uses LastDeliveredID
				results, err := s.XReadGroup(ctx, XReadGroupOptions{
					Group:    group,
					Consumer: consumer,
					Count:    count,
					Block:    -1,
					Keys:     keys,
				})
				if err != nil {
					return err
				}
				// NOACK：master 端消息不在 PEL，replica 需同步确认
				if noAck {
					for _, result := range results {
						for streamKey, entries := range result {
							if len(entries) == 0 {
								continue
							}
							ids := make([]string, len(entries))
							for i, e := range entries {
								ids[i] = e.ID
							}
							if _, err := s.XAck(streamKey, group, ids...); err != nil {
								return err
							}
						}
					}
				}
				return nil
			default:
				i++
			}
		}

	case "XGROUP":
		if len(args) >= 2 {
			sub := strings.ToUpper(string(args[1]))
			switch sub {
			case "CREATE":
				if len(args) >= 5 {
					key := string(args[2])
					group := string(args[3])
					startID := string(args[4])
					err := s.XGroupCreate(key, group, startID)
					return err
				}
			case "DESTROY":
				if len(args) >= 4 {
					key := string(args[2])
					group := string(args[3])
					err := s.XGroupDestroy(key, group)
					return err
				}
			case "SETID":
				if len(args) >= 5 {
					key := string(args[2])
					group := string(args[3])
					id := string(args[4])
					err := s.XGroupSetID(key, group, id)
					return err
				}
			case "DELCONSUMER":
				if len(args) >= 5 {
					key := string(args[2])
					group := string(args[3])
					consumer := string(args[4])
					_, err := s.XGroupDelConsumer(key, group, consumer)
					return err
				}
			case "CREATECONSUMER":
				if len(args) >= 5 {
					key := string(args[2])
					group := string(args[3])
					consumer := string(args[4])
					_, err := s.XGroupCreateConsumer(key, group, consumer)
					return err
				}
			default:
				logger.Logger.Debug().Str("sub", sub).Msg("收到未处理的 XGROUP 子命令")
			}
		}

	}
	return nil
}

// writeCmdZRangeStore handles a group of replicated write commands.
func (s *BotreonStore) writeCmdZRangeStore(ctx context.Context, cmd string, args [][]byte) error {
	if cmd != "ZRANGESTORE" || len(args) < 5 {
		return nil
	}
	dstKey := string(args[1])
	srcKey := string(args[2])
	minArg := string(args[3])
	maxArg := string(args[4])
	var opts ZRangeStoreOptions
	opts.DstKey = dstKey
	opts.SrcKey = srcKey
	opts.Min = minArg
	opts.Max = maxArg
	opts.LimitCount = -1
	i := 5
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "BYSCORE":
			opts.ByScore = true
			i++
		case "BYLEX":
			opts.ByLex = true
			i++
		case "REV":
			opts.Rev = true
			i++
		case "LIMIT":
			if i+2 >= len(args) {
				return nil
			}
			off, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil {
				return fmt.Errorf("invalid LIMIT offset %q: %w", args[i+1], err)
			}
			cnt, err := strconv.ParseInt(string(args[i+2]), 10, 64)
			if err != nil {
				return fmt.Errorf("invalid LIMIT count %q: %w", args[i+2], err)
			}
			opts.LimitOffset, opts.LimitCount = off, cnt
			i += 3
		case "WITHSCORES":
			i++
		default:
			i++
		}
	}
	if opts.ByScore {
		minS, maxS := minArg, maxArg
		if opts.Rev {
			minS, maxS = maxArg, minArg
		}
		var err error
		opts.MinScore, opts.MinExclusive, err = parseScoreForStore(minS)
		if err != nil {
			return err
		}
		opts.MaxScore, opts.MaxExclusive, err = parseScoreForStore(maxS)
		if err != nil {
			return err
		}
	}
	_, err := s.ZRangeStore(opts)
	return err
}

// parseScoreForStore parses a score bound that may be prefixed with "(".
func parseScoreForStore(s string) (float64, bool, error) {
	exclusive := false
	if len(s) > 0 && s[0] == '(' {
		exclusive = true
		s = s[1:]
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, false, fmt.Errorf("invalid score %q: %w", s, err)
	}
	return v, exclusive, nil
}

// writeCmdCopy handles a group of replicated write commands.
func (s *BotreonStore) writeCmdCopy(ctx context.Context, cmd string, args [][]byte) error {
	if len(args) < 3 {
		return nil
	}
	srcKey := string(args[1])
	dstKey := string(args[2])
	replace := false
	i := 3
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "REPLACE":
			replace = true
			i++
		case "DB":
			i += 2
		default:
			i++
		}
	}
	srcType, tErr := s.Type(srcKey)
	if tErr != nil || srcType == "none" {
		return nil
	}
	dstExists, dErr := s.Exists(dstKey)
	if dErr != nil {
		logger.Logger.Warn().Err(dErr).Str("dstKey", dstKey).Msg("COPY: Exists check failed, proceeding with copy")
	}
	if dstExists && !replace {
		return nil
	}
	return s.copyKeyValueByType(srcKey, dstKey, srcType)
}

// copyKeyValueByType copies the value of srcKey into dstKey using the
// already-resolved source type. Bulk and stream-like types are delegated to
// copyComplexKeyByType to keep each helper focused.
func (s *BotreonStore) copyKeyValueByType(srcKey, dstKey, srcType string) error {
	switch srcType {
	case "stream", "hyperloglog", "TIMESERIES", "TSDB-TYPE", "TSDB":
		return s.copyComplexKeyByType(srcKey, dstKey, srcType)
	}
	switch srcType {
	case "string":
		val, gErr := s.Get(srcKey)
		if gErr != nil {
			return gErr
		}
		return s.Set(dstKey, val)
	case "list":
		length, lErr := s.LLen(srcKey)
		if lErr != nil {
			return lErr
		}
		if length == 0 {
			if _, dErr := s.Del(dstKey); dErr != nil {
				logger.Logger.Warn().Err(dErr).Str("dstKey", dstKey).Msg("COPY: failed to clear empty list destination")
			}
			return nil
		}
		items, lrErr := s.LRange(srcKey, 0, int64(length))
		if lrErr != nil {
			return lrErr
		}
		if len(items) == 0 {
			return nil
		}
		if _, dErr := s.Del(dstKey); dErr != nil {
			logger.Logger.Warn().Err(dErr).Str("dstKey", dstKey).Msg("COPY: failed to clear list destination before RPush")
		}
		_, rErr := s.RPush(dstKey, items...)
		return rErr
	case "hash":
		data, hErr := s.HGetAll(srcKey)
		if hErr != nil {
			return hErr
		}
		if len(data) == 0 {
			return nil
		}
		if _, dErr := s.Del(dstKey); dErr != nil {
			logger.Logger.Warn().Err(dErr).Str("dstKey", dstKey).Msg("COPY: failed to clear hash destination before HMSet")
		}
		fv := make(map[string]any, len(data))
		for k, v := range data {
			fv[k] = string(v)
		}
		return s.HMSet(dstKey, fv)
	case "set":
		members, mErr := s.SMembers(srcKey)
		if mErr != nil {
			return mErr
		}
		if len(members) == 0 {
			return nil
		}
		if _, dErr := s.Del(dstKey); dErr != nil {
			logger.Logger.Warn().Err(dErr).Str("dstKey", dstKey).Msg("COPY: failed to clear set destination before SAdd")
		}
		_, addErr := s.SAdd(dstKey, members...)
		return addErr
	case "zset":
		zMembers, zErr := s.ZRange(srcKey, 0, -1)
		if zErr != nil {
			return zErr
		}
		if len(zMembers) == 0 {
			return nil
		}
		if _, dErr := s.Del(dstKey); dErr != nil {
			logger.Logger.Warn().Err(dErr).Str("dstKey", dstKey).Msg("COPY: failed to clear zset destination before ZAdd")
		}
		zAdd := make([]ZSetMember, len(zMembers))
		for i, m := range zMembers {
			zAdd[i] = ZSetMember{Score: m.Score, Member: m.Member}
		}
		return s.ZAdd(dstKey, zAdd)
	case "json":
		vals, jErr := s.JSONGet(srcKey, "$")
		if jErr != nil {
			return jErr
		}
		if len(vals) == 0 {
			return nil
		}
		if _, dErr := s.Del(dstKey); dErr != nil {
			logger.Logger.Warn().Err(dErr).Str("dstKey", dstKey).Msg("COPY: failed to clear json destination")
		}
		_, _, setErr := s.JSONSet(JSONSetOptions{
			Key:   dstKey,
			Path:  "$",
			Value: vals[0],
			NX:    false,
			XX:    false,
		})
		return setErr
	}
	return nil
}

// copyComplexKeyByType copies stream / HLL / timeseries / geo values by
// replaying their logical entries or using DUMP/RESTORE.
func (s *BotreonStore) copyComplexKeyByType(srcKey, dstKey, srcType string) error {
	switch srcType {
	case "stream":
		entries, xErr := s.XRange(
			srcKey,
			"-",
			"+",
			0,
		)
		if xErr != nil {
			return xErr
		}
		if _, dErr := s.Del(dstKey); dErr != nil {
			return dErr
		}
		if len(entries) == 0 {
			return s.CreateEmptyStream(dstKey)
		}
		for _, e := range entries {
			f := make(map[string]string, len(e.Fields))
			for k, v := range e.Fields {
				f[k] = string(v)
			}
			if _, err := s.XAdd(
				dstKey,
				StreamXAddOptions{},
				e.ID,
				f,
			); err != nil {
				return err
			}
		}
		return nil
	case "hyperloglog":
		data, dErr := s.Dump(srcKey)
		if dErr != nil {
			return dErr
		}
		if _, err := s.Del(dstKey); err != nil {
			return err
		}
		return s.Restore(
			dstKey,
			data,
			0,
			false,
		)
	case "TIMESERIES", "TSDB-TYPE", "TSDB":
		dps, tsErr := s.TSRange(
			srcKey,
			"-",
			"+",
			0,
		)
		if tsErr != nil {
			return tsErr
		}
		if _, dErr := s.Del(dstKey); dErr != nil {
			return dErr
		}
		if len(dps) == 0 {
			return nil
		}
		for _, dp := range dps {
			if _, err := s.TSAdd(
				dstKey,
				dp.Timestamp,
				dp.Value,
				TSAddOptions{},
			); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// writeCmdGeoSearchStore handles a group of replicated write commands.
func (s *BotreonStore) writeCmdGeoSearchStore(ctx context.Context, cmd string, args [][]byte) error {
	if cmd == "GEOSEARCHSTORE" {
		if len(args) >= 6 {
			dstKey := string(args[1])
			srcKey := string(args[2])
			var centerLon, centerLat float64
			var radius, boxHeight float64
			var unit string
			var count int
			var storeDist bool
			searchByBox := false
			i := 3
			if i < len(args) && strings.EqualFold(string(args[i]), "FROMMEMBER") {
				if i+1 >= len(args) {
					return errors.New("invalid GEOSEARCHSTORE FROMMEMBER: missing member")
				}
				member := string(args[i+1])
				positions, gpErr := s.GeoPos(srcKey, member)
				if gpErr != nil {
					return fmt.Errorf("GEOSEARCHSTORE FROMMEMBER GeoPos %q: %w", member, gpErr)
				}
				if len(positions) == 0 {
					return fmt.Errorf("GEOSEARCHSTORE FROMMEMBER: member %q not found", member)
				}
				if positions[0][0] == 0 && positions[0][1] == 0 {
					// 主侧镜像：坐标为 0,0 时主侧返回 0 未写——从侧跳过一致。
					return nil
				}
				centerLon = positions[0][1]
				centerLat = positions[0][0]
				i += 2
			} else if i < len(args) && strings.EqualFold(string(args[i]), "FROMLONLAT") {
				if i+2 >= len(args) {
					return errors.New("invalid GEOSEARCHSTORE FROMLONLAT: missing coordinates")
				}
				var parseErr error
				centerLon, parseErr = strconv.ParseFloat(string(args[i+1]), 64)
				if parseErr != nil {
					return fmt.Errorf("invalid GEO FROMLONLAT longitude %q: %w", args[i+1], parseErr)
				}
				centerLat, parseErr = strconv.ParseFloat(string(args[i+2]), 64)
				if parseErr != nil {
					return fmt.Errorf("invalid GEO FROMLONLAT latitude %q: %w", args[i+2], parseErr)
				}
				i += 3
			} else {
				return fmt.Errorf("invalid GEOSEARCHSTORE: expected FROMMEMBER or FROMLONLAT at arg %d", i)
			}
			if i >= len(args) {
				return errors.New("invalid GEOSEARCHSTORE: missing BYRADIUS/BYBOX clause")
			}
			if strings.EqualFold(string(args[i]), "BYRADIUS") {
				if i+2 >= len(args) {
					return errors.New("invalid GEOSEARCHSTORE BYRADIUS: missing radius/unit")
				}
				var parseErr error
				radius, parseErr = strconv.ParseFloat(string(args[i+1]), 64)
				if parseErr != nil {
					return fmt.Errorf("invalid GEO BYRADIUS radius %q: %w", args[i+1], parseErr)
				}
				unit = string(args[i+2])
				i += 3
			} else if strings.EqualFold(string(args[i]), "BYBOX") {
				if i+3 >= len(args) {
					return errors.New("invalid GEOSEARCHSTORE BYBOX: missing width/height/unit")
				}
				var parseErr error
				width, parseErr := strconv.ParseFloat(string(args[i+1]), 64)
				if parseErr != nil {
					return fmt.Errorf("invalid GEO BYBOX width %q: %w", args[i+1], parseErr)
				}
				height, parseErr := strconv.ParseFloat(string(args[i+2]), 64)
				if parseErr != nil {
					return fmt.Errorf("invalid GEO BYBOX height %q: %w", args[i+2], parseErr)
				}
				unit = string(args[i+3])
				// Non-positive width/height: master returned 0 without writing.
				if width <= 0 || height <= 0 {
					return nil
				}
				radius = width
				boxHeight = height
				searchByBox = true
				i += 4
			} else {
				return fmt.Errorf("invalid GEOSEARCHSTORE: expected BYRADIUS or BYBOX at arg %d", i)
			}
			for i < len(args) {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "ASC", "DESC":
					i++
				case "COUNT":
					if i+1 >= len(args) {
						return errors.New("invalid GEOSEARCHSTORE COUNT: missing count")
					}
					var parseErr error
					count, parseErr = strconv.Atoi(string(args[i+1]))
					if parseErr != nil {
						return fmt.Errorf("invalid GEO COUNT %q: %w", args[i+1], parseErr)
					}
					i += 2
				case "STOREDIST":
					storeDist = true
					i++
				default:
					i++
				}
			}
			shape := "RADIUS"
			if searchByBox {
				shape = "BOX"
			}
			_, gsErr := s.GeoSearchStore(GeoSearchStoreOptions{
				DstKey:    dstKey,
				SrcKey:    srcKey,
				CenterLon: centerLon,
				CenterLat: centerLat,
				Radius:    radius,
				Unit:      unit,
				Count:     count,
				StoreDist: storeDist,
				Shape:     shape,
				BoxHeight: boxHeight,
			})
			return gsErr
		}

	}
	return nil
}

// writeCmdGeoRadius handles a group of replicated write commands.
func (s *BotreonStore) writeCmdGeoRadius(ctx context.Context, cmd string, args [][]byte) error {
	if cmd == "GEORADIUS" {
		// Replicated in canonical form: GEORADIUS key lon lat radius unit
		// [COUNT n] STORE|STOREDIST dst（master 在 geoRadiusCommon 显式传播）。
		if len(args) >= 7 {
			key := string(args[1])
			lon, lonErr := strconv.ParseFloat(string(args[2]), 64)
			if lonErr != nil {
				return fmt.Errorf("invalid GEORADIUS longitude %q: %w", args[2], lonErr)
			}
			lat, latErr := strconv.ParseFloat(string(args[3]), 64)
			if latErr != nil {
				return fmt.Errorf("invalid GEORADIUS latitude %q: %w", args[3], latErr)
			}
			radius, radErr := strconv.ParseFloat(string(args[4]), 64)
			if radErr != nil {
				return fmt.Errorf("invalid GEORADIUS radius %q: %w", args[4], radErr)
			}
			unit := string(args[5])
			count := 0
			storeDist := false
			var dstKey string
			i := 6
			for i < len(args) {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "COUNT":
					if i+1 >= len(args) {
						return nil
					}
					c, cErr := strconv.Atoi(string(args[i+1]))
					if cErr != nil {
						return fmt.Errorf("invalid GEORADIUS COUNT %q: %w", args[i+1], cErr)
					}
					count = c
					i += 2
				case "STORE":
					if i+1 >= len(args) {
						return nil
					}
					dstKey = string(args[i+1])
					storeDist = false
					i += 2
				case "STOREDIST":
					if i+1 >= len(args) {
						return nil
					}
					dstKey = string(args[i+1])
					storeDist = true
					i += 2
				default:
					return nil
				}
			}
			if dstKey == "" {
				return nil // read-only GEORADIUS should not be replicated
			}
			_, gErr := s.GeoSearchStore(GeoSearchStoreOptions{
				DstKey:    dstKey,
				SrcKey:    key,
				CenterLon: lon,
				CenterLat: lat,
				Radius:    radius,
				Unit:      unit,
				Count:     count,
				StoreDist: storeDist,
				Shape:     "RADIUS",
				BoxHeight: 0,
			})
			return gErr
		}

	}
	return nil
}

// writeCmdJSON handles a group of replicated write commands.
func (s *BotreonStore) writeCmdJSON(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	// JSON commands
	case "JSON.SET":
		if len(args) >= 4 {
			key := string(args[1])
			path := string(args[2])
			value := string(args[3])
			nx, xx := false, false
			for i := 4; i < len(args); i++ {
				opt := strings.ToUpper(string(args[i]))
				if opt == "NX" {
					nx = true
				}
				if opt == "XX" {
					xx = true
				}
			}
			_, _, jErr := s.JSONSet(JSONSetOptions{
				Key:   key,
				Path:  path,
				Value: value,
				NX:    nx,
				XX:    xx,
			})
			return jErr
		}

	case "JSON.DEL":
		if len(args) >= 2 {
			key := string(args[1])
			paths := make([]string, 0)
			for i := 2; i < len(args); i++ {
				paths = append(paths, string(args[i]))
			}
			_, jErr := s.JSONDel(key, paths...)
			return jErr
		}

	case "JSON.ARRAPPEND":
		if len(args) >= 4 {
			key := string(args[1])
			path := string(args[2])
			values := make([]string, 0)
			for i := 3; i < len(args); i++ {
				values = append(values, string(args[i]))
			}
			_, jErr := s.JSONArrAppend(key, path, values...)
			return jErr
		}

	case "JSON.NUMINCRBY":
		if len(args) >= 4 {
			key := string(args[1])
			path := string(args[2])
			increment, _ := strconv.ParseFloat(string(args[3]), 64)
			_, jErr := s.JSONNumIncrBy(key, path, increment)
			return jErr
		}

	case "JSON.NUMMULTBY":
		if len(args) >= 4 {
			key := string(args[1])
			path := string(args[2])
			multiplier, _ := strconv.ParseFloat(string(args[3]), 64)
			_, jErr := s.JSONNumMultBy(key, path, multiplier)
			return jErr
		}

	case "JSON.CLEAR":
		if len(args) >= 2 {
			key := string(args[1])
			path := "$"
			if len(args) >= 3 {
				path = string(args[2])
			}
			_, jErr := s.JSONClear(key, path)
			return jErr
		}

	}
	return nil
}

// writeCmdTSMeta handles a group of replicated write commands.
func (s *BotreonStore) writeCmdTSMeta(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	// TimeSeries commands
	case "TS.CREATE":
		if len(args) >= 2 {
			key := string(args[1])
			opts := TSCreateOptions{}
			i := 2
			for i < len(args) {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "RETENTION":
					i++
					if i < len(args) {
						var parseErr error
						opts.Retention, parseErr = strconv.ParseInt(string(args[i]), 10, 64)
						if parseErr != nil {
							return fmt.Errorf("invalid TS.CREATE RETENTION %q: %w", args[i], parseErr)
						}
					}
				case "ENCODING":
					i++
					if i < len(args) {
						opts.Encoding = string(args[i])
					}
				case "DUPLICATE_POLICY":
					i++
					if i < len(args) {
						opts.DuplicatePolicy = string(args[i])
					}
				}
				i++
			}
			return s.TSCreate(key, opts)
		}

	case "TS.ADD":
		if len(args) >= 4 {
			key := string(args[1])
			var timestamp int64
			if string(args[2]) == "*" {
				timestamp = time.Now().UnixNano() / int64(time.Millisecond)
			} else {
				var parseErr error
				timestamp, parseErr = strconv.ParseInt(string(args[2]), 10, 64)
				if parseErr != nil {
					return fmt.Errorf("invalid TS.ADD timestamp %q: %w", args[2], parseErr)
				}
			}
			value, valueErr := strconv.ParseFloat(string(args[3]), 64)
			if valueErr != nil {
				return fmt.Errorf("invalid TS.ADD value %q: %w", args[3], valueErr)
			}
			opts := TSAddOptions{}
			i := 4
			for i < len(args) {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "ON_DUPLICATE":
					if i+1 < len(args) {
						opts.OnDuplicate = string(args[i+1])
						i += 2
					} else {
						i++
					}
				case "RETENTION":
					if i+1 < len(args) {
						if r, rErr := strconv.ParseInt(string(args[i+1]), 10, 64); rErr == nil {
							opts.Retention = r
						}
						i += 2
					} else {
						i++
					}
				default:
					i++
				}
			}
			_, tsErr := s.TSAdd(
				key,
				timestamp,
				value,
				opts,
			)
			return tsErr
		}

	case "TS.DEL":
		if len(args) >= 4 {
			key := string(args[1])
			start := string(args[2])
			stop := string(args[3])
			_, tsErr := s.TSDel(key, start, stop)
			return tsErr
		}

	case "TS.MADD":
		// TS.MADD key ts val [key ts val ...]
		if len(args) >= 4 && (len(args)-1)%3 == 0 {
			for i := 1; i+2 < len(args); i += 3 {
				key := string(args[i])
				var timestamp int64
				if string(args[i+1]) == "*" {
					timestamp = time.Now().UnixNano() / int64(time.Millisecond)
				} else {
					var parseErr error
					timestamp, parseErr = strconv.ParseInt(string(args[i+1]), 10, 64)
					if parseErr != nil {
						return fmt.Errorf("invalid TS.MADD timestamp %q: %w", args[i+1], parseErr)
					}
				}
				value, valueErr := strconv.ParseFloat(string(args[i+2]), 64)
				if valueErr != nil {
					return fmt.Errorf("invalid TS.MADD value %q: %w", args[i+2], valueErr)
				}
				if _, err := s.TSAdd(
					key,
					timestamp,
					value,
					TSAddOptions{},
				); err != nil {
					return fmt.Errorf("TS.MADD %s: %w", key, err)
				}
			}
			return nil
		}

	}
	return nil
}

// writeCmdTSIncr handles a group of replicated write commands.
func (s *BotreonStore) writeCmdTSIncr(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "TS.INCRBY":
		if len(args) >= 3 {
			key := string(args[1])
			value, valueErr := strconv.ParseFloat(string(args[2]), 64)
			if valueErr != nil {
				return fmt.Errorf("invalid TS.INCRBY value %q: %w", args[2], valueErr)
			}
			var timestamp int64
			opts := TSAddOptions{}
			i := 3
			for i < len(args) {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "TIMESTAMP":
					if i+1 < len(args) {
						var parseErr error
						timestamp, parseErr = strconv.ParseInt(string(args[i+1]), 10, 64)
						if parseErr != nil {
							return fmt.Errorf("invalid TS.INCRBY timestamp %q: %w", args[i+1], parseErr)
						}
						i += 2
					} else {
						i++
					}
				case "ON_DUPLICATE":
					if i+1 < len(args) {
						opts.OnDuplicate = string(args[i+1])
						i += 2
					} else {
						i++
					}
				case "RETENTION":
					if i+1 < len(args) {
						if r, rErr := strconv.ParseInt(string(args[i+1]), 10, 64); rErr == nil {
							opts.Retention = r
						}
						i += 2
					} else {
						i++
					}
				default:
					i++
				}
			}
			_, err := s.TSIncrBy(
				key,
				timestamp,
				value,
				opts,
			)
			return err
		}

	case "TS.CREATERULE":
		// TS.CREATERULE source dest AGGREGATION aggregator bucketDuration
		if len(args) >= 6 && strings.EqualFold(string(args[3]), "AGGREGATION") {
			sourceKey := string(args[1])
			destKey := string(args[2])
			aggregator := string(args[4])
			bucketDuration, parseErr := strconv.ParseInt(string(args[5]), 10, 64)
			if parseErr != nil {
				return fmt.Errorf("invalid TS.CREATERULE bucket: %w", parseErr)
			}
			return s.TSAddRule(
				sourceKey,
				destKey,
				aggregator,
				bucketDuration,
			)
		}

	case "TS.DELETERULE":
		if len(args) >= 6 && strings.EqualFold(string(args[3]), "AGGREGATION") {
			sourceKey := string(args[1])
			destKey := string(args[2])
			aggregator := string(args[4])
			bucketDuration, parseErr := strconv.ParseInt(string(args[5]), 10, 64)
			if parseErr != nil {
				return fmt.Errorf("invalid TS.DELETERULE bucket: %w", parseErr)
			}
			return s.TSDelRule(
				sourceKey,
				destKey,
				aggregator,
				bucketDuration,
			)
		}

	}
	return nil
}

// writeCmdStreamAckDel handles a group of replicated write commands.
func (s *BotreonStore) writeCmdStreamAckDel(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "XACKDEL":
		// XACKDEL key group [KEEPREF|DELREF|ACKED] IDS n id [id ...]
		if len(args) >= 5 {
			key := string(args[1])
			group := string(args[2])
			mode := "KEEPREF"
			idsStart := 3
			next := strings.ToUpper(string(args[3]))
			if next == "KEEPREF" || next == "DELREF" || next == "ACKED" {
				mode = next
				idsStart = 4
			}
			if idsStart >= len(args) || !strings.EqualFold(string(args[idsStart]), "IDS") {
				return fmt.Errorf("invalid XACKDEL: expected IDS clause at arg %d", idsStart)
			}
			if idsStart+1 >= len(args) {
				return errors.New("invalid XACKDEL: missing ID count after IDS")
			}
			numIDs, nErr := strconv.Atoi(string(args[idsStart+1]))
			if nErr != nil || numIDs < 1 || idsStart+2+numIDs > len(args) {
				return fmt.Errorf(
					"invalid XACKDEL numids %q: parsed=%d idsStart=%d args=%d",
					args[idsStart+1],
					numIDs,
					idsStart,
					len(args),
				)
			}
			ids := make([]string, numIDs)
			for i := range numIDs {
				ids[i] = string(args[idsStart+2+i])
			}
			if _, err := s.XAck(key, group, ids...); err != nil {
				return fmt.Errorf("XACKDEL XAck: %w", err)
			}
			switch mode {
			case "KEEPREF":
				if _, err := s.XDel(key, ids...); err != nil {
					return fmt.Errorf("XACKDEL XDel: %w", err)
				}
			case "DELREF":
				for _, id := range ids {
					if _, err := s.XDel(key, id); err != nil {
						return fmt.Errorf("XACKDEL XDel: %w", err)
					}
					if err := s.XAckDelRemoveRefs(key, id); err != nil {
						return fmt.Errorf("XACKDEL remove refs: %w", err)
					}
				}
			case "ACKED":
				for _, id := range ids {
					allAcked, aErr := s.XIsAckedByAllGroups(key, id)
					if aErr != nil {
						return fmt.Errorf("XACKDEL IsAcked: %w", aErr)
					}
					if allAcked {
						if _, err := s.XDel(key, id); err != nil {
							return fmt.Errorf("XACKDEL XDel: %w", err)
						}
					}
				}
			}
			return nil
		}

	case "XDELEX":
		// XDELEX key id [id ...] — same as XDEL
		if len(args) >= 3 {
			key := string(args[1])
			ids := make([]string, 0, len(args)-2)
			for i := 2; i < len(args); i++ {
				ids = append(ids, string(args[i]))
			}
			_, err := s.XDel(key, ids...)
			return err
		}

	case "XNACK":
		// XNACK key group consumer id [id ...]
		if len(args) >= 5 {
			key := string(args[1])
			group := string(args[2])
			consumer := string(args[3])
			ids := make([]string, 0, len(args)-4)
			for i := 4; i < len(args); i++ {
				ids = append(ids, string(args[i]))
			}
			_, err := s.XNack(
				key,
				group,
				consumer,
				ids...,
			)
			return err
		}

	case "XSETID":
		// XSETID key last-id [ENTRIESADDED n] [MAXDELETEDID id]
		if len(args) >= 3 {
			key := string(args[1])
			lastID := string(args[2])
			var entriesAdded int64 = -1
			var maxDeletedID string
			for i := 3; i < len(args); i++ {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "ENTRIESADDED":
					if i+1 >= len(args) {
						return nil
					}
					n, pErr := strconv.ParseInt(string(args[i+1]), 10, 64)
					if pErr != nil {
						return fmt.Errorf("invalid ENTRIESADDED: %w", pErr)
					}
					entriesAdded = n
					i++
				case "MAXDELETEDID":
					if i+1 >= len(args) {
						return nil
					}
					maxDeletedID = string(args[i+1])
					i++
				}
			}
			return s.XSetID(
				key,
				lastID,
				entriesAdded,
				maxDeletedID,
			)
		}

	case "XCFGSET":
		// Internal no-op config command — accept for wire compatibility.
		return nil

	}
	return nil
}

// writeCmdMisc handles a group of replicated write commands.
func (s *BotreonStore) writeCmdMisc(ctx context.Context, cmd string, args [][]byte) error {
	switch cmd {
	case "BZMPOP":
		// Non-blocking equivalent: BZMPOP timeout numkeys key... MIN|MAX [COUNT n]
		// Same approach as BZPOPMAX/BZPOPMIN — do not block on replica.
		if len(args) >= 5 {
			numKeys, kErr := strconv.Atoi(string(args[2]))
			if kErr != nil || numKeys < 1 || 3+numKeys > len(args) {
				return nil
			}
			keys := make([]string, numKeys)
			for i := range numKeys {
				keys[i] = string(args[3+i])
			}
			modifier := strings.ToUpper(string(args[3+numKeys]))
			if modifier != "MIN" && modifier != "MAX" {
				return nil
			}
			count := 1
			if len(args) >= 5+numKeys && strings.EqualFold(string(args[4+numKeys]), "COUNT") {
				if c, cErr := strconv.Atoi(string(args[5+numKeys])); cErr == nil && c > 0 {
					count = c
				}
			}
			_, _, err := s.ZMPop(keys, modifier, count)
			return err
		}

	case "MOVE", "SWAPDB":
		// Single-DB server: no-ops that still advance offset on master.
		return nil

	// ========== P1.5: 修复复制数据丢失 ==========

	case "RESTORE", "RESTORE-ASKING":
		if len(args) >= 3 {
			key := string(args[1])
			replace := false

			// 尝试新格式：RESTORE key ttl serializedData [REPLACE] [ABSTTL]
			if len(args) >= 4 {
				ttlMS, parseErr := strconv.ParseInt(string(args[2]), 10, 64)
				if parseErr == nil {
					serializedData := string(args[3])
					absttl := false
					for i := 4; i < len(args); i++ {
						upper := strings.ToUpper(string(args[i]))
						switch upper {
						case "REPLACE":
							replace = true
						case "ABSTTL":
							absttl = true
						}
					}
					var ttl time.Duration
					if absttl {
						now := time.Now().UnixMilli()
						if ttlMS > now {
							ttl = time.Duration(ttlMS-now) * time.Millisecond
						}
					} else {
						ttl = time.Duration(ttlMS) * time.Millisecond
					}
					err := s.Restore(
						key,
						[]byte(serializedData),
						ttl,
						replace,
					)
					return err
				}
			}

			// 旧格式：RESTORE key serializedData [REPLACE]
			serializedData := string(args[2])
			for i := 3; i < len(args); i++ {
				if strings.EqualFold(string(args[i]), "REPLACE") {
					replace = true
				}
			}
			err := s.Restore(
				key,
				[]byte(serializedData),
				0,
				replace,
			)
			return err
		}

	case "FLUSHDB", "FLUSHALL":
		err := s.FlushDB()
		s.ClearCaches()
		return err

	}
	return nil
}

// writeCmdXAutoClaim handles a group of replicated write commands.
func (s *BotreonStore) writeCmdXAutoClaim(ctx context.Context, cmd string, args [][]byte) error {
	if cmd == "XAUTOCLAIM" {
		if len(args) >= 7 {
			key := string(args[1])
			group := string(args[2])
			consumer := string(args[3])
			minIdleTime, _ := strconv.ParseInt(string(args[4]), 10, 64)
			start := string(args[5])
			opts := XAutoClaimOptions{Count: 100, JustID: false}
			for i := 6; i < len(args); i++ {
				opt := strings.ToUpper(string(args[i]))
				switch opt {
				case "COUNT":
					if i+1 < len(args) {
						count, parseErr := strconv.ParseInt(string(args[i+1]), 10, 64)
						if parseErr == nil {
							opts.Count = count
						}
						i++
					}
				case "JUSTID":
					opts.JustID = true
				case "IDLE":
					if i+1 < len(args) {
						if v, parseErr := strconv.ParseInt(string(args[i+1]), 10, 64); parseErr == nil {
							opts.IdleMS = v
						}
						i++
					}
				case "TIME":
					if i+1 < len(args) {
						if v, parseErr := strconv.ParseInt(string(args[i+1]), 10, 64); parseErr == nil {
							opts.TimeMS = v
						}
						i++
					}
				case "RETRYCOUNT":
					if i+1 < len(args) {
						if v, parseErr := strconv.ParseInt(string(args[i+1]), 10, 64); parseErr == nil {
							opts.RetryCount = v
						}
						i++
					}
				case "FORCE":
					opts.Force = true
				}
			}
			_, err := s.XAutoClaim(
				key,
				group,
				consumer,
				minIdleTime,
				start,
				opts,
			)
			return err
		}

	}
	return nil
}

// writeCmdSort handles a group of replicated write commands.
type sortStoreOptions struct {
	key           string
	destKey       string
	byPattern     string
	getPatterns   []string
	offset, count int64
	asc, alpha    bool
}

// parseSortStoreOptions parses SORT arguments up to the STORE destination.
func parseSortStoreOptions(args [][]byte) (sortStoreOptions, error) {
	opts := sortStoreOptions{
		key:         string(args[1]),
		count:       -1,
		asc:         true,
		getPatterns: []string{},
	}
	i := 2
	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "BY":
			if i+1 < len(args) {
				opts.byPattern = string(args[i+1])
				i += 2
			} else {
				i++
			}
		case "GET":
			if i+1 < len(args) {
				opts.getPatterns = append(opts.getPatterns, string(args[i+1]))
				i += 2
			} else {
				i++
			}
		case "LIMIT":
			if i+2 < len(args) {
				var parseErr error
				opts.offset, parseErr = strconv.ParseInt(string(args[i+1]), 10, 64)
				if parseErr != nil {
					return opts, fmt.Errorf("invalid SORT LIMIT offset %q: %w", args[i+1], parseErr)
				}
				opts.count, parseErr = strconv.ParseInt(string(args[i+2]), 10, 64)
				if parseErr != nil {
					return opts, fmt.Errorf("invalid SORT LIMIT count %q: %w", args[i+2], parseErr)
				}
				i += 3
			} else {
				i++
			}
		case "ASC":
			opts.asc = true
			i++
		case "DESC":
			opts.asc = false
			i++
		case "ALPHA":
			opts.alpha = true
			i++
		case "STORE":
			if i+1 < len(args) {
				opts.destKey = string(args[i+1])
				i += 2
			} else {
				i++
			}
		default:
			i++
		}
	}
	return opts, nil
}

// sortLoadValues loads source values and optional scores for SORT key.
// The bool result is false for unsupported key types (handled as no-op).
func (s *BotreonStore) sortLoadValues(key string) ([]string, []float64, bool, error) {
	keyType, tErr := s.Type(key)
	if tErr != nil {
		return nil, nil, false, fmt.Errorf("SORT: failed to get type for key %s: %w", key, tErr)
	}
	values := []string{}
	scores := []float64{}
	switch keyType {
	case "list":
		listValues, err := s.LRange(key, 0, -1)
		if err == nil {
			values = listValues
		} else {
			values = []string{}
		}
	case "set":
		setValues, err := s.SMembers(key)
		if err == nil {
			values = setValues
		} else {
			values = []string{}
		}
	case "string":
		val, gErr := s.Get(key)
		if gErr != nil {
			return nil, nil, false, fmt.Errorf("SORT: failed to get string key %s: %w", key, gErr)
		}
		values = []string{val}
	case "zset":
		members, zErr := s.ZRange(key, 0, -1)
		if zErr != nil {
			return nil, nil, false, fmt.Errorf("SORT: failed to ZRange key %s: %w", key, zErr)
		}
		for _, m := range members {
			values = append(values, m.Member)
			scores = append(scores, m.Score)
		}
	default:
		return nil, nil, false, nil
	}
	return values, scores, true, nil
}

// applySortStore runs BY/numeric sort/LIMIT/GET and stores the result list.
func (s *BotreonStore) applySortStore(opts sortStoreOptions, values []string, scores []float64) error {
	// 应用 BY pattern
	if opts.byPattern != "" && len(values) > 0 {
		weights := make([]float64, len(values))
		for idx, val := range values {
			targetKey := strings.Replace(
				opts.byPattern,
				"*",
				val,
				1,
			)
			weightVal, wErr := s.Get(targetKey)
			if wErr != nil {
				logger.Logger.Warn().Err(wErr).Str("key", targetKey).Msg("SORT BY: failed to get weight key, using default")
			}
			if weightVal != "" {
				if f, parseErr := strconv.ParseFloat(weightVal, 64); parseErr == nil {
					weights[idx] = f
				} else {
					weights[idx] = float64(idx)
				}
			} else {
				weights[idx] = float64(idx)
			}
		}
		scores = weights
		opts.alpha = false
	}

	// 数值排序
	if len(scores) == 0 && !opts.alpha && len(values) > 0 {
		scores = make([]float64, len(values))
		for idx, v := range values {
			if f, parseErr := strconv.ParseFloat(v, 64); parseErr == nil {
				scores[idx] = f
			} else {
				scores[idx] = 0
			}
		}
	}

	// 排序 — 使用标准库（O(n log n)），保持 values/scores 同步
	type sortItem struct {
		value string
		score float64
	}
	items := make([]sortItem, len(values))
	for i := range values {
		items[i] = sortItem{value: values[i]}
		if i < len(scores) {
			items[i].score = scores[i]
		}
	}
	slices.SortFunc(items, func(a, b sortItem) int {
		if opts.alpha {
			if opts.asc {
				return cmp.Compare(a.value, b.value)
			}
			return cmp.Compare(b.value, a.value)
		}
		if opts.asc {
			return cmp.Compare(a.score, b.score)
		}
		return cmp.Compare(b.score, a.score)
	})
	for i := range items {
		values[i] = items[i].value
	}
	if len(scores) > 0 {
		scores = make([]float64, len(items))
		for i := range items {
			scores[i] = items[i].score
		}
	}

	// LIMIT
	if opts.offset > 0 {
		if opts.offset >= int64(len(values)) {
			values = []string{}
		} else if opts.offset < int64(len(values)) {
			values = values[opts.offset:]
		}
	}
	if opts.count >= 0 && int64(len(values)) > opts.count {
		values = values[:opts.count]
	}

	// 应用 GET patterns（Redis 语义：对每个元素依次应用所有 pattern，
	// 即 pattern 为内层循环；# 表示取排序值本身）
	if len(opts.getPatterns) > 0 {
		finalValues := make([]string, 0, len(values)*len(opts.getPatterns))
		for _, val := range values {
			for _, pattern := range opts.getPatterns {
				if pattern == "#" {
					finalValues = append(finalValues, val)
					continue
				}
				targetKey := strings.Replace(
					pattern,
					"*",
					val,
					1,
				)
				targetVal, gErr := s.Get(targetKey)
				if gErr != nil {
					logger.Logger.Warn().Err(gErr).Str("key", targetKey).Msg("SORT GET: failed to get target key")
					targetVal = ""
				}
				finalValues = append(finalValues, targetVal)
			}
		}
		values = finalValues
	}

	// STORE — 存为 list
	if _, dErr := s.Del(opts.destKey); dErr != nil {
		logger.Logger.Warn().Err(dErr).Str("destKey", opts.destKey).Msg("SORT STORE: failed to clear destination")
	}
	for _, v := range values {
		if _, rErr := s.RPush(opts.destKey, v); rErr != nil {
			return fmt.Errorf("SORT STORE: failed to RPush to %s: %w", opts.destKey, rErr)
		}
	}
	return nil
}

// writeCmdSort handles replicated SORT ... STORE commands.
func (s *BotreonStore) writeCmdSort(ctx context.Context, cmd string, args [][]byte) error {
	if len(args) < 2 {
		return nil
	}
	opts, err := parseSortStoreOptions(args)
	if err != nil {
		return err
	}
	// 只处理带 STORE 选项的 SORT（否则是只读操作）
	if opts.destKey == "" {
		return nil
	}
	values, scores, ok, err := s.sortLoadValues(opts.key)
	if err != nil || !ok {
		return err
	}
	return s.applySortStore(opts, values, scores)
}
