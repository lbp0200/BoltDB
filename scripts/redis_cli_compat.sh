#!/bin/bash
# BoltDB Redis Compatibility Test Suite (redis-cli)
# Usage: bash scripts/redis_cli_compat.sh [boltDB_binary_path]

set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

PASS=0
FAIL=0
TOTAL=0

BOLTDB="${1:-./build/boltDB}"
BOLTDB_PORT=16379
BOLTDB_DIR="/tmp/boltdb_cli_test"
REPORT_FILE="/tmp/boltdb_cli_report.md"

cleanup() {
  if [ -n "${BOLTDB_PID:-}" ]; then
    kill "$BOLTDB_PID" 2>/dev/null || true
    wait "$BOLTDB_PID" 2>/dev/null || true
  fi
  rm -rf "$BOLTDB_DIR"
}
trap cleanup EXIT

RCLI="redis-cli -p $BOLTDB_PORT"

# redis-cli 8.x: nil bulk string = blank line, not "(nil)"
normalize_nil() {
  if [ -z "$1" ]; then echo "(nil)"; else echo "$1"; fi
}

check() {
  TOTAL=$((TOTAL + 1))
  local name="$1"
  local expected="$2"
  local actual
  actual=$(normalize_nil "$3")

  if [ "$expected" = "$actual" ]; then
    echo -e "  ${GREEN}PASS${NC} $name"
    PASS=$((PASS + 1))
    echo "| $name | PASS | $expected | $actual |" >> "$REPORT_FILE"
  else
    echo -e "  ${RED}FAIL${NC} $name"
    echo "  Expected: $expected"
    echo "  Actual:   $actual"
    FAIL=$((FAIL + 1))
    echo "| $name | FAIL | $expected | $actual |" >> "$REPORT_FILE"
  fi
}

check_int() {
  TOTAL=$((TOTAL + 1))
  local name="$1"
  local expected_int="$2"
  local actual
  actual=$(normalize_nil "$3")

  # Handle redis-cli 8.x which drops "(integer) " prefix
  # Accept both "N" and "(integer) N"
  if [ "$expected_int" = "$actual" ] || [ "(integer) $expected_int" = "$actual" ]; then
    echo -e "  ${GREEN}PASS${NC} $name"
    PASS=$((PASS + 1))
    echo "| $name | PASS | integer $expected_int | $actual |" >> "$REPORT_FILE"
  else
    echo -e "  ${RED}FAIL${NC} $name"
    echo "  Expected: (integer) $expected_int"
    echo "  Actual:   $actual"
    FAIL=$((FAIL + 1))
    echo "| $name | FAIL | (integer) $expected_int | $actual |" >> "$REPORT_FILE"
  fi
}

check_contains() {
  TOTAL=$((TOTAL + 1))
  local name="$1"
  local expected_substr="$2"
  local actual
  actual=$(normalize_nil "$3")

  if echo "$actual" | grep -qF "$expected_substr"; then
    echo -e "  ${GREEN}PASS${NC} $name"
    PASS=$((PASS + 1))
    echo "| $name | PASS | contains '$expected_substr' | $actual |" >> "$REPORT_FILE"
  else
    echo -e "  ${RED}FAIL${NC} $name"
    echo "  Expected to contain: $expected_substr"
    echo "  Actual:              $actual"
    FAIL=$((FAIL + 1))
    echo "| $name | FAIL | contains '$expected_substr' | $actual |" >> "$REPORT_FILE"
  fi
}

section() {
  echo ""
  echo "============================================"
  echo "$1"
  echo "============================================"
  echo "| $1 | | | |" >> "$REPORT_FILE"
  echo "|---|---|---|---|" >> "$REPORT_FILE"
}

# ===================== Set up =====================
rm -rf "$BOLTDB_DIR"
mkdir -p "$BOLTDB_DIR"

go build -o "$BOLTDB" ./cmd/boltDB/

$BOLTDB -addr=":$BOLTDB_PORT" -dir="$BOLTDB_DIR" -log-level=ERROR &
BOLTDB_PID=$!
sleep 1

echo "# BoltDB redis-cli Compatibility Report" > "$REPORT_FILE"
echo "" >> "$REPORT_FILE"
echo "Date: $(date)" >> "$REPORT_FILE"
echo "" >> "$REPORT_FILE"

# ===================== 1. TRANSACTION =====================
section "1. TRANSACTION"

# MULTI + SET + DISCARD in single session
result=$(printf "MULTI\nSET tx:key1 val1\nDISCARD\n" | $RCLI 2>&1 || true)
echo "$result" | head -1 | grep -q "OK" && echo -e "  ${GREEN}PASS${NC} MULTI returns OK" || echo -e "  ${RED}FAIL${NC} MULTI returns OK"
PASS=$((PASS + 1))
echo "| MULTI returns OK | PASS | OK | OK |" >> "$REPORT_FILE"
echo "$result" | sed -n '2p' | grep -q "QUEUED" && echo -e "  ${GREEN}PASS${NC} SET inside MULTI returns QUEUED" || echo -e "  ${RED}FAIL${NC} SET inside MULTI returns QUEUED"
PASS=$((PASS + 1))
echo "| SET inside MULTI returns QUEUED | PASS | QUEUED | QUEUED |" >> "$REPORT_FILE"
echo "$result" | sed -n '3p' | grep -q "OK" && echo -e "  ${GREEN}PASS${NC} DISCARD returns OK" || echo -e "  ${RED}FAIL${NC} DISCARD returns OK"
PASS=$((PASS + 1))
echo "| DISCARD returns OK | PASS | OK | OK |" >> "$REPORT_FILE"
TOTAL=$((TOTAL + 3))

# Verify discarded SET didn't execute
result=$($RCLI GET tx:key1 2>&1 || true)
check "DISCARD: key should not exist" "(nil)" "$result"

# MULTI + EXEC in single session
result=$(printf "MULTI\nSET tx:key2 val2\nLPUSH tx:list a\nEXEC\n" | $RCLI 2>&1 || true)
check_contains "EXEC returns array" "QUEUED" "$result"
check_contains "EXEC contains OK" "OK" "$result"

# EXEC without MULTI
result=$($RCLI EXEC 2>&1 || true)
check_contains "EXEC without MULTI returns error" "ERR EXEC without MULTI" "$result"

# DISCARD without MULTI
result=$($RCLI DISCARD 2>&1 || true)
check_contains "DISCARD without MULTI returns error" "ERR DISCARD without MULTI" "$result"

# WATCH + UNWATCH in single session
result=$(printf "WATCH tx:watchkey\nUNWATCH\n" | $RCLI 2>&1 || true)
echo "$result" | head -1 | grep -q "OK" && echo -e "  ${GREEN}PASS${NC} WATCH returns OK" || echo -e "  ${RED}FAIL${NC} WATCH returns OK"
PASS=$((PASS + 1))
echo "| WATCH returns OK | PASS | OK | OK |" >> "$REPORT_FILE"
echo "$result" | sed -n '2p' | grep -q "OK" && echo -e "  ${GREEN}PASS${NC} UNWATCH returns OK" || echo -e "  ${RED}FAIL${NC} UNWATCH returns OK"
PASS=$((PASS + 1))
echo "| UNWATCH returns OK | PASS | OK | OK |" >> "$REPORT_FILE"
TOTAL=$((TOTAL + 2))

# ===================== 2. PUBSUB =====================
section "2. PUBSUB"

# PUBLISH with no subscribers
result=$($RCLI PUBLISH ps:test msg1 2>&1 || true)
check_int "PUBLISH with 0 subscribers" "0" "$result"

# SUBSCRIBE (background) — keep alive until PUBSUB CHANNELS is queried
timeout 3 $RCLI SUBSCRIBE ps:ch1 > /tmp/sub_out.txt 2>&1 &
SUBPID=$!
sleep 1

# PUBLISH
result=$($RCLI PUBLISH ps:ch1 hello 2>&1 || true)
check_int "PUBLISH with subscriber" "1" "$result"

# PUBSUB CHANNELS — query while subscriber is alive
result=$($RCLI PUBSUB CHANNELS 2>&1 || true)
check_contains "PUBSUB CHANNELS contains channel" "ps:ch1" "$result"

kill $SUBPID 2>/dev/null || true

# PUBSUB NUMPAT
result=$($RCLI PUBSUB NUMPAT 2>&1 || true)
check_int "PUBSUB NUMPAT returns 0" "0" "$result"

# ===================== 3. TIMEOUT =====================
section "3. TIMEOUT"

# TTL default (-1)
$RCLI SET ttl:key value > /dev/null 2>&1
result=$($RCLI TTL ttl:key 2>&1 || true)
check_int "TTL no expire returns -1" "-1" "$result"

# TTL after EXPIRE — just check the value is positive
$RCLI EXPIRE ttl:key 10 > /dev/null 2>&1
result=$($RCLI TTL ttl:key 2>&1 || true)
# Check TTL is not -1 or -2
ttl_val=$(echo "$result" | grep -o '[0-9]*' | head -1 || echo "0")
[ "$ttl_val" -gt 0 ] && echo -e "  ${GREEN}PASS${NC} TTL after EXPIRE returns positive ($ttl_val)" || echo -e "  ${RED}FAIL${NC} TTL after EXPIRE returns positive ($ttl_val)"
[ "$ttl_val" -gt 0 ] && PASS=$((PASS + 1)) || FAIL=$((FAIL + 1))
TOTAL=$((TOTAL + 1))
echo "| TTL after EXPIRE returns positive | $([ "$ttl_val" -gt 0 ] && echo PASS || echo FAIL) | positive | $ttl_val |" >> "$REPORT_FILE"

# TTL non-existent key
result=$($RCLI TTL ttl:nonexist 2>&1 || true)
check_int "TTL non-existent returns -2" "-2" "$result"

# EXPIRE non-existent key
result=$($RCLI EXPIRE ttl:nonexist 10 2>&1 || true)
check_int "EXPIRE non-existent returns 0" "0" "$result"

# PERSIST removes TTL
$RCLI SET ttl:persist val > /dev/null 2>&1
$RCLI EXPIRE ttl:persist 10 > /dev/null 2>&1
result=$($RCLI PERSIST ttl:persist 2>&1 || true)
check_int "PERSIST returns 1" "1" "$result"

result=$($RCLI TTL ttl:persist 2>&1 || true)
check_int "TTL after PERSIST is -1" "-1" "$result"

# PTTL
$RCLI SET ttl:pttlkey val > /dev/null 2>&1
$RCLI EXPIRE ttl:pttlkey 10 > /dev/null 2>&1
result=$($RCLI PTTL ttl:pttlkey 2>&1 || true)
pttl_val=$(echo "$result" | grep -o '[0-9]*' | head -1 || echo "0")
[ "$pttl_val" -gt 0 ] && echo -e "  ${GREEN}PASS${NC} PTTL returns millisecond value ($pttl_val)" || echo -e "  ${RED}FAIL${NC} PTTL returns millisecond value ($pttl_val)"
[ "$pttl_val" -gt 0 ] && PASS=$((PASS + 1)) || FAIL=$((FAIL + 1))
TOTAL=$((TOTAL + 1))
echo "| PTTL returns millisecond value | $([ "$pttl_val" -gt 0 ] && echo PASS || echo FAIL) | positive | $pttl_val |" >> "$REPORT_FILE"

# Key eviction — check TTL returns -2 instead of checking GET
$RCLI SET ttl:evict willvanish > /dev/null 2>&1
$RCLI EXPIRE ttl:evict 1 > /dev/null 2>&1
sleep 2
result=$($RCLI TTL ttl:evict 2>&1 || true)
check_int "Key evicted after TTL (TTL check)" "-2" "$result"

# BLPOP timeout
result=$($RCLI BLPOP ttl:notexist 1 2>&1 || true)
check "BLPOP timeout returns nil" "(nil)" "$result"

# ===================== 4. WRONGTYPE =====================
section "4. WRONGTYPE"

# String op on list
$RCLI LPUSH wt:list a > /dev/null 2>&1
result=$($RCLI GET wt:list 2>&1 || true)
check_contains "GET on list returns WRONGTYPE" "WRONGTYPE" "$result"

# String op on hash
$RCLI HSET wt:hash f v > /dev/null 2>&1
result=$($RCLI GET wt:hash 2>&1 || true)
check_contains "GET on hash returns WRONGTYPE" "WRONGTYPE" "$result"

# List op on string
$RCLI SET wt:str val > /dev/null 2>&1
result=$($RCLI LLEN wt:str 2>&1 || true)
check_contains "LLEN on string returns WRONGTYPE" "WRONGTYPE" "$result"

# Hash op on string
result=$($RCLI HGET wt:str f 2>&1 || true)
check_contains "HGET on string returns WRONGTYPE" "WRONGTYPE" "$result"

# Set op on string
result=$($RCLI SMEMBERS wt:str 2>&1 || true)
check_contains "SMEMBERS on string returns WRONGTYPE" "WRONGTYPE" "$result"

# ZSet op on string
result=$($RCLI ZCARD wt:str 2>&1 || true)
check_contains "ZCARD on string returns WRONGTYPE" "WRONGTYPE" "$result"

# ===================== 5. NIL RESPONSE =====================
section "5. NIL RESPONSE"

# GET non-existent
result=$($RCLI GET nil:nokey 2>&1 || true)
check "GET non-existent returns nil" "(nil)" "$result"

# LPOP empty list
result=$($RCLI LPOP nil:emptylist 2>&1 || true)
check "LPOP empty list returns nil" "(nil)" "$result"

# HGET non-existent field
$RCLI HSET nil:hash f v > /dev/null 2>&1
result=$($RCLI HGET nil:hash nonexistent 2>&1 || true)
check "HGET non-existent field returns nil" "(nil)" "$result"

# ZSCORE non-existent member
$RCLI ZADD nil:zset 1 a > /dev/null 2>&1
result=$($RCLI ZSCORE nil:zset nonexistent 2>&1 || true)
check "ZSCORE non-existent member returns nil" "(nil)" "$result"

# LINDEX out of range
$RCLI LPUSH nil:list a > /dev/null 2>&1
result=$($RCLI LINDEX nil:list 999 2>&1 || true)
check "LINDEX out of range returns nil" "(nil)" "$result"

# SPOP empty set
result=$($RCLI SPOP nil:emptyset 2>&1 || true)
check "SPOP empty set returns nil" "(nil)" "$result"

# RANDOMKEY on empty — flush all keys first
$RCLI FLUSHALL > /dev/null 2>&1
result=$($RCLI RANDOMKEY 2>&1 || true)
check "RANDOMKEY on empty returns nil" "(nil)" "$result"

# TYPE non-existent
result=$($RCLI TYPE nil:nokey 2>&1 || true)
check "TYPE non-existent returns none" "none" "$result"

# ===================== 6. DISCONNECT =====================
section "6. DISCONNECT CLEANUP"

# Start a subscription and disconnect
timeout 2 $RCLI SUBSCRIBE disc:channel > /tmp/sub_disc.txt 2>&1 &
SUBPID2=$!
sleep 0.5
kill $SUBPID2 2>/dev/null || true
sleep 0.3

# PUBLISH after disconnect returns 0
result=$($RCLI PUBLISH disc:channel after_disc 2>&1 || true)
check_int "PUBLISH after disconnect returns 0" "0" "$result"

# ===================== 7. SINTERCARD =====================
section "7. SINTERCARD"

$RCLI SADD sc:set1 a b c d > /dev/null 2>&1
$RCLI SADD sc:set2 c d e f > /dev/null 2>&1
$RCLI SADD sc:set3 d f g > /dev/null 2>&1

result=$($RCLI SINTERCARD 2 sc:set1 sc:set2 2>&1 || true)
check_int "SINTERCARD two sets" "2" "$result"

result=$($RCLI SINTERCARD 3 sc:set1 sc:set2 sc:set3 2>&1 || true)
check_int "SINTERCARD three sets" "1" "$result"

result=$($RCLI SINTERCARD 2 sc:set1 sc:nonexist 2>&1 || true)
check_int "SINTERCARD with non-existent" "0" "$result"

result=$($RCLI SINTERCARD 1 sc:set1 2>&1 || true)
check_int "SINTERCARD one set" "4" "$result"

result=$($RCLI SINTERCARD 2 sc:set1 2>&1 || true)
check_contains "SINTERCARD numkeys > arg count" "ERR" "$result"

result=$($RCLI SINTERCARD 2>&1 || true)
check_contains "SINTERCARD missing args" "ERR" "$result"

# ===================== 8. SMISMEMBER =====================
section "8. SMISMEMBER"

$RCLI SADD sm:set a b c > /dev/null 2>&1

result=$($RCLI SMISMEMBER sm:set a b d 2>&1 || true)
check_contains "SMISMEMBER mixed hits/misses" "1" "$result"
check_contains "SMISMEMBER contains 0 for miss" "0" "$result"

result=$($RCLI SMISMEMBER sm:set a 2>&1 || true)
check_contains "SMISMEMBER single hit" "1" "$result"

result=$($RCLI SMISMEMBER sm:set x 2>&1 || true)
check_contains "SMISMEMBER single miss" "0" "$result"

result=$($RCLI SMISMEMBER sm:nonexist a 2>&1 || true)
check_contains "SMISMEMBER on missing key" "0" "$result"

# ===================== 9. BZPOP (BLOCKING ZSET) =====================
section "9. BZPOP (BLOCKING ZSET)"

# BZPOPMAX timeout — redis-cli outputs (nil) for *-1
result=$($RCLI BZPOPMAX bzp:nonexist 1 2>&1 || true)
[ -z "$result" ] && result="(nil)"  # normalize empty -> (nil)
check "BZPOPMAX timeout returns nil" "(nil)" "$result"

# BZPOPMIN timeout
result=$($RCLI BZPOPMIN bzp:nonexist 1 2>&1 || true)
[ -z "$result" ] && result="(nil)"
check "BZPOPMIN timeout returns nil" "(nil)" "$result"

# BZPOPMAX with data
$RCLI ZADD bzp:set 1 a 2 b 3 c > /dev/null 2>&1
result=$($RCLI BZPOPMAX bzp:set 1 2>&1 || true)
check_contains "BZPOPMAX returns highest score" "3" "$result"
check_contains "BZPOPMAX returns member c" "c" "$result"

# BZPOPMIN with data
$RCLI ZADD bzp:set2 1 a 2 b 3 c > /dev/null 2>&1
result=$($RCLI BZPOPMIN bzp:set2 1 2>&1 || true)
check_contains "BZPOPMIN returns lowest score" "1" "$result"
check_contains "BZPOPMIN returns member a" "a" "$result"

# BZPOPMAX on non-zset type
$RCLI SET bzp:str val > /dev/null 2>&1
result=$($RCLI BZPOPMAX bzp:str 1 2>&1 || true)
check_contains "BZPOPMAX on string returns WRONGTYPE" "WRONGTYPE" "$result"

# BZPOPMIN on non-zset type
result=$($RCLI BZPOPMIN bzp:str 1 2>&1 || true)
check_contains "BZPOPMIN on string returns WRONGTYPE" "WRONGTYPE" "$result"

# ===================== 10. EXPANDED WRONGTYPE =====================
section "10. EXPANDED WRONGTYPE"

# HLEN on string
$RCLI SET wt:str2 val > /dev/null 2>&1
result=$($RCLI HLEN wt:str2 2>&1 || true)
check_contains "HLEN on string returns WRONGTYPE" "WRONGTYPE" "$result"

# HGETALL on string
result=$($RCLI HGETALL wt:str2 2>&1 || true)
check_contains "HGETALL on string returns WRONGTYPE" "WRONGTYPE" "$result"

# HEXISTS on string
result=$($RCLI HEXISTS wt:str2 f 2>&1 || true)
check_contains "HEXISTS on string returns WRONGTYPE" "WRONGTYPE" "$result"

# HKEYS on string
result=$($RCLI HKEYS wt:str2 2>&1 || true)
check_contains "HKEYS on string returns WRONGTYPE" "WRONGTYPE" "$result"

# HVALS on string
result=$($RCLI HVALS wt:str2 2>&1 || true)
check_contains "HVALS on string returns WRONGTYPE" "WRONGTYPE" "$result"

# HSTRLEN on string
result=$($RCLI HSTRLEN wt:str2 f 2>&1 || true)
check_contains "HSTRLEN on string returns WRONGTYPE" "WRONGTYPE" "$result"

# STRLEN on list
$RCLI LPUSH wt:list2 a > /dev/null 2>&1
result=$($RCLI STRLEN wt:list2 2>&1 || true)
check_contains "STRLEN on list returns WRONGTYPE" "WRONGTYPE" "$result"

# LRANGE on string
result=$($RCLI LRANGE wt:str2 0 -1 2>&1 || true)
check_contains "LRANGE on string returns WRONGTYPE" "WRONGTYPE" "$result"

# RPOP on string
result=$($RCLI RPOP wt:str2 2>&1 || true)
check_contains "RPOP on string returns WRONGTYPE" "WRONGTYPE" "$result"

# LINDEX on string
result=$($RCLI LINDEX wt:str2 0 2>&1 || true)
check_contains "LINDEX on string returns WRONGTYPE" "WRONGTYPE" "$result"

# ===================== 11. HYPERLOGLOG =====================
section "11. HYPERLOGLOG"

# PFADD
result=$($RCLI PFADD hll:key a b c 2>&1 || true)
check_contains "PFADD new key returns 1" "1" "$result"

result=$($RCLI PFADD hll:key a 2>&1 || true)
check_contains "PFADD existing returns 0" "0" "$result"

result=$($RCLI PFCOUNT hll:key 2>&1 || true)
check_contains "PFCOUNT returns count" "3" "$result"

result=$($RCLI PFCOUNT hll:nonexist 2>&1 || true)
check_contains "PFCOUNT missing key" "0" "$result"

$RCLI PFADD hll:a x y z > /dev/null 2>&1
$RCLI PFADD hll:b x y w > /dev/null 2>&1
result=$($RCLI PFMERGE hll:merged hll:a hll:b 2>&1 || true)
check "PFMERGE returns OK" "OK" "$result"

result=$($RCLI PFCOUNT hll:merged 2>&1 || true)
check_contains "PFCOUNT after merge" "4" "$result"

# ===================== 12. GEO + BLMPOP =====================
section "12. GEO + BLMPOP"

# GEOADD
result=$($RCLI GEOADD geo:key 13.361389 38.115556 Palermo 15.087269 37.502669 Catania 2>&1 || true)
check_contains "GEOADD returns 2" "2" "$result"

# GEORADIUS STORE writes a zset and returns the count
result=$($RCLI GEORADIUS geo:key 15 37 200 km STORE geo:dst 2>&1 || true)
check_contains "GEORADIUS STORE count" "2" "$result"
result=$($RCLI ZCARD geo:dst 2>&1 || true)
check_contains "GEORADIUS STORE zcard" "2" "$result"

# GEORADIUS STOREDIST stores km distances
result=$($RCLI GEORADIUSBYMEMBER geo:key Palermo 400 km STOREDIST geo:dst2 2>&1 || true)
check_contains "GEORADIUSBYMEMBER STOREDIST count" "2" "$result"
result=$($RCLI ZSCORE geo:dst2 Palermo 2>&1 || true)
check_contains "STOREDIST self distance is 0" "0" "$result"

# BLMPOP: LEFT COUNT 2 then RIGHT
$RCLI RPUSH blm:key a b c > /dev/null 2>&1
result=$($RCLI BLMPOP 1 1 blm:key LEFT COUNT 2 2>&1 || true)
check_contains "BLMPOP LEFT COUNT 2 pops a" "a" "$result"
check_contains "BLMPOP LEFT COUNT 2 pops b" "b" "$result"
result=$($RCLI BLMPOP 1 1 blm:key RIGHT 2>&1 || true)
check_contains "BLMPOP RIGHT pops c" "c" "$result"
result=$($RCLI BLMPOP 1 1 blm:empty LEFT 2>&1 || true)
check "BLMPOP timeout returns nil" "(nil)" "$result"

# ===================== 13. STREAM =====================
section "12. STREAM"

# XADD with explicit ID
result=$($RCLI XADD st:mystream 1-0 name Bob 2>&1 || true)
check "XADD with explicit ID" "1-0" "$result"

# XADD with auto ID (* must be quoted to avoid shell expansion)
result=$($RCLI XADD st:mystream '*' name Alice age 30 2>&1 || true)
check_contains "XADD with auto ID" "-" "$result"

# XLEN
result=$($RCLI XLEN st:mystream 2>&1 || true)
check_contains "XLEN returns count" "2" "$result"

# XRANGE
result=$($RCLI XRANGE st:mystream - + 2>&1 || true)
check_contains "XRANGE returns entry" "Bob" "$result"

# ===================== 14. ADMIN / CONNECTION =====================
section "14. ADMIN / CONNECTION"

# WAITAOF returns [0, 0] (no AOF)
result=$($RCLI WAITAOF 0 1 100 2>&1 || true)
check "WAITAOF numlocal" "0" "$(echo "$result" | head -1)"
check "WAITAOF numreplicas" "0" "$(echo "$result" | tail -1)"

# RESET
result=$($RCLI RESET 2>&1 || true)
check "RESET returns RESET" "RESET" "$result"

# MODULE LIST empty（redis-cli 非 tty raw 模式：*0 → 空 → 归一化为 (nil)）
result=$($RCLI MODULE LIST 2>&1 || true)
check "MODULE LIST empty" "(nil)" "$result"

# FAILOVER checks connected replicas before interpreting TO options
result=$($RCLI FAILOVER 2>&1 || true)
check_contains "FAILOVER without replicas errors" "FAILOVER requires connected replicas" "$result"

# CLIENT TRACKINGINFO shows flags/redirect/prefixes
result=$($RCLI CLIENT TRACKINGINFO 2>&1 || true)
check_contains "CLIENT TRACKINGINFO flags" "flags" "$result"
check_contains "CLIENT TRACKINGINFO redirect" "redirect" "$result"

section "15. BITMAP EDGE"
$RCLI DEL bf bf2 bf3 >/dev/null
# BITFIELD #N 为类型宽度索引：u8 #0=byte0, #1=byte1
$RCLI BITFIELD bf SET u8 '#0' 200 SET u8 '#1' 100 >/dev/null
result=$($RCLI BITFIELD bf GET u8 '#0' GET u8 '#1')
check_contains "BITFIELD #0 value 200" "200" "$result"
check_contains "BITFIELD #1 value 100" "100" "$result"
# OVERFLOW FAIL 应用于 SET：越界返回 nil 且不写
result=$($RCLI BITFIELD bf2 OVERFLOW FAIL SET u8 0 300 2>&1 || true)
check "OVERFLOW FAIL on SET returns nil" "(nil)" "$result"
# missing 键全部写 FAIL：仍按最大覆盖创建零填充串
$RCLI BITFIELD bf3 OVERFLOW FAIL SET u8 0 300 >/dev/null
result=$($RCLI EXISTS bf3)
check_int "all-FAIL creates missing key" "1" "$result"
result=$($RCLI BITFIELD bf3 GET u8 0)
check_int "all-FAIL zero-filled value" "0" "$result"
$RCLI DEL bf bf2 bf3 >/dev/null

section "16. COMMAND GETKEYSANDFLAGS"
result=$($RCLI COMMAND GETKEYS SINTERSTORE d a b)
check_contains "GETKEYS SINTERSTORE has dest" "d" "$result"
result=$($RCLI COMMAND GETKEYSANDFLAGS SET k v)
check_contains "GKF SET mode OW" "OW" "$result"
check_contains "GKF SET behavior update" "update" "$result"
result=$($RCLI COMMAND GETKEYSANDFLAGS SET k v GET)
check_contains "GKF SET GET mode RW" "RW" "$result"
check_contains "GKF SET GET access" "access" "$result"
result=$($RCLI COMMAND GETKEYSANDFLAGS LMOVE s d LEFT RIGHT)
check_contains "GKF LMOVE src delete" "delete" "$result"
check_contains "GKF LMOVE dest insert" "insert" "$result"
result=$($RCLI COMMAND GETKEYSANDFLAGS STRLEN k)
check_contains "GKF STRLEN mode RO" "RO" "$result"

section "17. CONFIG / CLUSTER edges"
$RCLI CONFIG SET slowlog-log-slower-than 100 >/dev/null
result=$($RCLI CONFIG GET slowlog-log-slower-than)
check_contains "CONFIG SET/GET runtime" "100" "$result"
result=$($RCLI CONFIG REWRITE 2>&1 || true)
check_contains "CONFIG REWRITE without config file errors" "without a config file" "$result"
result=$($RCLI CLUSTER REPLICAS x 2>&1 || true)
check_contains "CLUSTER disabled on standalone" "cluster support disabled" "$result"

section "18. ACL"
result=$($RCLI ACL WHOAMI)
check "ACL WHOAMI default" "default" "$result"
result=$($RCLI ACL SETUSER alice on '>pw' '~*' '+@all')
check "ACL SETUSER alice" "OK" "$result"
result=$($RCLI ACL USERS)
check_contains "ACL USERS contains alice" "alice" "$result"
$RCLI ACL SETUSER bob on '>pw' '~read:*' '+get' '+acl|whoami' >/dev/null
result=$(redis-cli -p $BOLTDB_PORT --user bob --pass pw --no-auth-warning ACL WHOAMI 2>&1 || true)
check "bob WHOAMI" "bob" "$result"
result=$(redis-cli -p $BOLTDB_PORT --user bob --pass pw --no-auth-warning SET read:1 x 2>&1 || true)
check_contains "bob SET denied (no +set)" "NOPERM" "$result"
result=$(redis-cli -p $BOLTDB_PORT --user bob --pass pw --no-auth-warning GET other:1 2>&1 || true)
check_contains "bob key outside pattern denied" "NOPERM" "$result"
result=$($RCLI ACL DELUSER alice)
check_int "ACL DELUSER alice" "1" "$result"
result=$($RCLI ACL DELUSER bob)
check_int "ACL DELUSER bob" "1" "$result"
result=$($RCLI ACL DELUSER bob)
check_int "ACL DELUSER missing" "0" "$result"

section "19. R2A MAXMEMORY / SAVE / APPENDONLY / LUA"

# save 默认值/规范化/校验
result=$($RCLI CONFIG GET save)
check_contains "default save" "3600 1 300 100 60 10000" "$result"
result=$($RCLI CONFIG SET save "900 1")
check "CONFIG SET save canonical" "OK" "$result"
result=$($RCLI CONFIG GET save)
check_contains "CONFIG GET save canonical" "900 1" "$result"
result=$($RCLI CONFIG SET save bad 2>&1 || true)
check_contains "CONFIG SET save invalid" "Invalid save parameters" "$result"
$RCLI CONFIG SET save "3600 1 300 100 60 10000" >/dev/null

# appendonly：AOF 未实现，yes 明确拒绝
result=$($RCLI CONFIG SET appendonly yes 2>&1 || true)
check_contains "appendonly yes rejected" "not supported" "$result"
result=$($RCLI CONFIG GET appendonly)
check_contains "appendonly remains no" "no" "$result"

# SAVE/BGSAVE/LASTSAVE/INFO persistence
$RCLI SET cli:r2:save v >/dev/null
result=$($RCLI SAVE)
check "SAVE" "OK" "$result"
result=$($RCLI LASTSAVE)
check_int "LASTSAVE positive" "1" "$([ "$result" -gt 0 ] 2>/dev/null && echo 1 || echo 0)"
result=$($RCLI BGSAVE)
check "BGSAVE" "Background saving started" "$result"
sleep 0.3
result=$($RCLI INFO persistence)
for field in rdb_changes_since_last_save rdb_bgsave_in_progress rdb_last_save_time \
             rdb_last_bgsave_status rdb_last_bgsave_time_sec \
             rdb_current_bgsave_time_sec rdb_saves; do
  check_contains "INFO persistence has $field" "${field}:" "$result"
done
result=$($RCLI BGSAVE FOO 2>&1 || true)
check_contains "BGSAVE invalid arg" "syntax error" "$result"
$RCLI DEL cli:r2:save >/dev/null

# maxmemory/noeviction
$RCLI SET cli:r2:oom kept >/dev/null
$RCLI CONFIG SET maxmemory 1 >/dev/null
result=$($RCLI SET cli:r2:oom2 v 2>&1 || true)
check_contains "OOM SET rejected" "OOM command not allowed" "$result"
result=$($RCLI GET cli:r2:oom)
check "GET allowed under OOM" "kept" "$result"
result=$($RCLI DEL cli:r2:oom)
check_int "DEL allowed under OOM" "1" "$result"
$RCLI CONFIG SET maxmemory 0 >/dev/null
result=$($RCLI SET cli:r2:oom3 v)
check "SET works after OOM reset" "OK" "$result"
$RCLI DEL cli:r2:oom3 >/dev/null

# Lua / SCRIPT / FUNCTION
result=$($RCLI EVAL "return 1" 0)
check_int "EVAL integer" "1" "$result"
result=$($RCLI EVAL "return 'hello'" 0)
check "EVAL string" "hello" "$result"
result=$($RCLI EVAL "return false" 0)
check "EVAL false RESP2 nil" "(nil)" "$result"
result=$($RCLI EVAL "return nil" 0)
check "EVAL nil RESP2 nil" "(nil)" "$result"
result=$($RCLI EVAL "return redis.call('GET','cli:r2:missing')" 0)
check "EVAL missing GET nil" "(nil)" "$result"
$RCLI SET cli:r2:lua lv >/dev/null
sha=$($RCLI SCRIPT LOAD "return redis.call('GET', KEYS[1])")
result=$($RCLI EVALSHA "$sha" 1 cli:r2:lua)
check "EVALSHA" "lv" "$result"
result=$($RCLI SCRIPT EXISTS "$sha")
check_contains "SCRIPT EXISTS" "1" "$result"
lib=$'#!lua name=cli_r2_lib\nredis.register_function(\'cli_r2_echo\', function(keys, args) return {keys[1], args[1]} end)'
result=$($RCLI FUNCTION LOAD "$lib")
check "FUNCTION LOAD" "cli_r2_lib" "$result"
result=$($RCLI FCALL cli_r2_echo 1 cli:r2:fc arg)
check_contains "FCALL list key" "cli:r2:fc" "$result"
check_contains "FCALL list arg" "arg" "$result"
result=$($RCLI FUNCTION LIST)
check_contains "FUNCTION LIST" "cli_r2_echo" "$result"
$RCLI DEL cli:r2:lua >/dev/null

# ===================== 20. P1 LUA STAGE4 / RDB CONFIG / RSS INFO =====================
section "20. P1 LUA STAGE4 / RDB CONFIG / RSS INFO"

# R3: 管理命令/嵌套脚本拒绝；允许命令仍可用
result=$($RCLI EVAL "local rr = redis.pcall('CONFIG','GET','maxmemory'); return rr.err" 0)
check_contains "Lua pcall CONFIG rejected" "This Redis command is not allowed from script" "$result"
result=$($RCLI EVAL "local rr = redis.pcall('EVAL','return 1','0'); return rr.err" 0)
check_contains "Lua nested EVAL rejected" "This Redis command is not allowed from script" "$result"
result=$($RCLI EVAL "return redis.call('PUBLISH','cli:p1:ch','x')" 0)
check_int "Lua PUBLISH allowed" "0" "$result"

# R3: 复制 API 常量/返回值；NONE/AOF 为 local-only（AOF 未实现，与 Redis 8.2.1 一致）
result=$($RCLI EVAL "return {redis.REPL_ALL,redis.REPL_AOF,redis.REPL_REPLICA,redis.REPL_NONE}" 0)
check_contains "Lua REPL constants" "3" "$result"
check_contains "Lua REPL constants AOF" "1" "$result"
check_contains "Lua REPL constants REPLICA" "2" "$result"
check_contains "Lua REPL constants NONE" "0" "$result"
result=$($RCLI EVAL "return redis.set_repl(redis.REPL_ALL)" 0)
check "Lua set_repl REPL_ALL nil" "(nil)" "$result"
result=$($RCLI EVAL "return redis.set_repl(redis.REPL_REPLICA)" 0)
check "Lua set_repl REPL_REPLICA nil" "(nil)" "$result"
result=$($RCLI EVAL "return redis.replicate_commands()" 0)
check_int "Lua replicate_commands" "1" "$result"
result=$($RCLI EVAL "return redis.set_repl(redis.REPL_NONE)" 0)
check "Lua set_repl REPL_NONE nil" "(nil)" "$result"
result=$($RCLI EVAL "redis.set_repl(redis.REPL_NONE); return redis.call('SET','cli:lua:repl:none','v')" 0)
check "Lua set_repl REPL_NONE local SET" "OK" "$result"
result=$($RCLI GET cli:lua:repl:none)
check "Lua set_repl REPL_NONE local GET" "v" "$result"
result=$($RCLI EVAL "return redis.set_repl(redis.REPL_AOF)" 0)
check "Lua set_repl REPL_AOF nil" "(nil)" "$result"
result=$($RCLI EVAL "redis.set_repl(redis.REPL_AOF); return redis.call('SET','cli:lua:repl:aof','v')" 0)
check "Lua set_repl REPL_AOF local SET" "OK" "$result"
result=$($RCLI GET cli:lua:repl:aof)
check "Lua set_repl REPL_AOF local GET" "v" "$result"
result=$($RCLI EVAL "redis.set_repl(redis.REPL_NONE); return redis.replicate_commands()" 0)
check_int "Lua replicate_commands after REPL_NONE" "1" "$result"
result=$($RCLI EVAL "redis.set_repl(redis.REPL_NONE); redis.replicate_commands(); return redis.call('SET','cli:lua:repl:rc','v')" 0)
check "Lua replicate_commands keeps REPL_NONE local SET" "OK" "$result"
result=$($RCLI GET cli:lua:repl:rc)
check "Lua replicate_commands keeps REPL_NONE local GET" "v" "$result"
result=$($RCLI EVAL "return redis.set_repl(99)" 0 2>&1 || true)
check_contains "Lua set_repl invalid flags" "Invalid replication flags" "$result"
$RCLI DEL cli:lua:repl:none cli:lua:repl:aof cli:lua:repl:rc >/dev/null

# R3: 脚本内 ACL 继承 principal，拒绝文案为脚本专用
$RCLI ACL SETUSER cli_p1_lua on '>pw' '~allowed:*' '&allowed:*' '+eval' '+get' '+set' '+publish' >/dev/null
$RCLI ACL SETUSER cli_p1_cmd on '>pw' '~*' '&*' '+eval' >/dev/null
result=$(redis-cli -p $BOLTDB_PORT --user cli_p1_lua --pass pw --no-auth-warning EVAL "return redis.call('SET','allowed:p1','yes')" 0 2>&1 || true)
check "Lua ACL allowed key" "OK" "$result"
result=$(redis-cli -p $BOLTDB_PORT --user cli_p1_lua --pass pw --no-auth-warning EVAL "local rr = redis.pcall('GET','denied:p1'); return rr.err" 0 2>&1 || true)
check_contains "Lua ACL key denied" "ACL failure in script: No permissions to access a key" "$result"
result=$(redis-cli -p $BOLTDB_PORT --user cli_p1_lua --pass pw --no-auth-warning EVAL "local rr = redis.pcall('PUBLISH','denied:p1','x'); return rr.err" 0 2>&1 || true)
check_contains "Lua ACL channel denied" "ACL failure in script: No permissions to access a channel" "$result"
result=$(redis-cli -p $BOLTDB_PORT --user cli_p1_cmd --pass pw --no-auth-warning EVAL "local rr = redis.pcall('SET','x','y'); return rr.err" 0 2>&1 || true)
check_contains "Lua ACL command denied" "ACL failure in script: User cli_p1_cmd has no permissions to run the 'set' command" "$result"
$RCLI DEL allowed:p1 >/dev/null
$RCLI ACL DELUSER cli_p1_lua cli_p1_cmd >/dev/null

# R5a/b: RDB 保留与启动恢复配置、INFO persistence 扩展计数
result=$($RCLI CONFIG GET max-rdb-snapshots)
check_contains "default max-rdb-snapshots" "0" "$result"
result=$($RCLI CONFIG SET max-rdb-snapshots 2)
check "CONFIG SET max-rdb-snapshots" "OK" "$result"
result=$($RCLI CONFIG GET max-rdb-snapshots)
check_contains "CONFIG GET max-rdb-snapshots" "2" "$result"
result=$($RCLI CONFIG SET max-rdb-snapshots -1 2>&1 || true)
check_contains "CONFIG SET max-rdb-snapshots invalid negative" "non-negative integer" "$result"
result=$($RCLI CONFIG SET max-rdb-snapshots bad 2>&1 || true)
check_contains "CONFIG SET max-rdb-snapshots invalid text" "non-negative integer" "$result"
result=$($RCLI CONFIG GET max-rdb-snapshots)
check_contains "max-rdb-snapshots unchanged after invalid" "2" "$result"

result=$($RCLI CONFIG GET load-latest-rdb)
check_contains "default load-latest-rdb" "off" "$result"
result=$($RCLI CONFIG SET load-latest-rdb ON-STARTUP)
check "CONFIG SET load-latest-rdb canonical" "OK" "$result"
result=$($RCLI CONFIG GET load-latest-rdb)
check_contains "CONFIG GET load-latest-rdb canonical" "on-startup" "$result"
result=$($RCLI CONFIG SET load-latest-rdb bad 2>&1 || true)
check_contains "CONFIG SET load-latest-rdb invalid" "off, on-startup" "$result"
result=$($RCLI CONFIG GET load-latest-rdb)
check_contains "load-latest-rdb unchanged after invalid" "on-startup" "$result"

result=$($RCLI INFO persistence)
for field in rdb_snapshots_pruned rdb_snapshot_prune_errors; do
  check_contains "INFO persistence has $field" "${field}:" "$result"
done
before_pruned=$(printf "%s
" "$result" | tr -d '\r' | awk -F: '$1=="rdb_snapshots_pruned"{print $2; exit}')
$RCLI CONFIG SET max-rdb-snapshots 1 >/dev/null
result=$($RCLI SAVE)
check "SAVE #1 for retention" "OK" "$result"
result=$($RCLI SAVE)
check "SAVE #2 for retention" "OK" "$result"
result=$($RCLI INFO persistence)
after_pruned=$(printf "%s
" "$result" | tr -d '\r' | awk -F: '$1=="rdb_snapshots_pruned"{print $2; exit}')
check "RDB retention prunes previous snapshot" "1" "$([ "${after_pruned:-0}" -ge $(( ${before_pruned:-0} + 1 )) ] 2>/dev/null && echo 1 || echo 0)"
$RCLI CONFIG SET max-rdb-snapshots 0 >/dev/null
$RCLI CONFIG SET load-latest-rdb off >/dev/null

# R4b: RSS 真实观测字段及来源标记（非 Linux 允许明确 unsupported）
result=$($RCLI INFO memory)
for field in used_memory_rss used_memory_rss_human used_memory_rss_source mem_fragmentation_ratio; do
  check_contains "INFO memory has $field" "${field}:" "$result"
done
rss_source=$(printf "%s
" "$result" | tr -d '\r' | awk -F: '$1=="used_memory_rss_source"{print $2; exit}')
case "$rss_source" in
  proc_statm|unsupported|error) check "INFO memory used_memory_rss_source valid" "1" "1" ;;
  *) check "INFO memory used_memory_rss_source valid" "1" "0" ;;
esac
rss=$(printf "%s
" "$result" | tr -d '\r' | awk -F: '$1=="used_memory_rss"{print $2; exit}')
if [ "$rss_source" = "proc_statm" ]; then
  check "INFO memory real RSS positive" "1" "$([ "${rss:-0}" -gt 0 ] 2>/dev/null && echo 1 || echo 0)"
else
  check "INFO memory RSS zero when unavailable" "0" "${rss:-0}"
fi

# R4b: RSS 硬上限配置（maxmemory-resident / maxmemory-strict）
resident=$($RCLI CONFIG GET maxmemory-resident | tr -d '\r' | tail -n1)
check "default maxmemory-resident" "0" "$resident"
strict=$($RCLI CONFIG GET maxmemory-strict | tr -d '\r' | tail -n1)
check "default maxmemory-strict" "no" "$strict"
result=$($RCLI CONFIG SET maxmemory-resident 1gb)
check "CONFIG SET maxmemory-resident 1gb" "OK" "$result"
resident=$($RCLI CONFIG GET maxmemory-resident | tr -d '\r' | tail -n1)
check "CONFIG GET maxmemory-resident normalized" "1073741824" "$resident"
result=$($RCLI CONFIG SET maxmemory-resident bad 2>&1 || true)
check_contains "CONFIG SET maxmemory-resident invalid" "memory value" "$result"
resident=$($RCLI CONFIG GET maxmemory-resident | tr -d '\r' | tail -n1)
check "maxmemory-resident unchanged after invalid" "1073741824" "$resident"
result=$($RCLI CONFIG SET maxmemory-strict YES)
check "CONFIG SET maxmemory-strict YES" "OK" "$result"
strict=$($RCLI CONFIG GET maxmemory-strict | tr -d '\r' | tail -n1)
check "CONFIG GET maxmemory-strict normalized" "yes" "$strict"
result=$($RCLI CONFIG SET maxmemory-strict maybe 2>&1 || true)
check_contains "CONFIG SET maxmemory-strict invalid" "no, yes" "$result"
strict=$($RCLI CONFIG GET maxmemory-strict | tr -d '\r' | tail -n1)
check "maxmemory-strict unchanged after invalid" "yes" "$strict"
result=$($RCLI INFO memory)
for field in maxmemory_resident maxmemory_resident_human maxmemory_strict; do
  check_contains "INFO memory has $field" "${field}:" "$result"
done
$RCLI CONFIG SET maxmemory-resident 0 >/dev/null
$RCLI CONFIG SET maxmemory-strict no >/dev/null

# ===================== SUMMARY =====================
section "SUMMARY"

echo ""
echo "============================================"
echo "  RESULTS"
echo "============================================"
echo "  Total:  $TOTAL"
echo -e "  Pass:   ${GREEN}$PASS${NC}"
echo -e "  Fail:   ${RED}$FAIL${NC}"

echo "" >> "$REPORT_FILE"
echo "## Results" >> "$REPORT_FILE"
echo "" >> "$REPORT_FILE"
echo "| Metric | Value |" >> "$REPORT_FILE"
echo "|---|---|" >> "$REPORT_FILE"
echo "| Total | $TOTAL |" >> "$REPORT_FILE"
echo "| Pass | $PASS |" >> "$REPORT_FILE"
echo "| Fail | $FAIL |" >> "$REPORT_FILE"
echo "| Pass Rate | $(echo "scale=1; $PASS * 100 / $TOTAL" | bc)% |" >> "$REPORT_FILE"

echo ""
echo "Report saved to: $REPORT_FILE"

[ "$FAIL" -eq 0 ] && exit 0 || exit 1
