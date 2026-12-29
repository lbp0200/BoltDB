#!/usr/bin/env node
/**
 * BoltDB Redis Compatibility Test Suite (node-redis).
 *
 * Usage:
 *   node scripts/redis_node_compat.mjs [--port PORT]
 *
 *   Without --port, automatically builds and starts a temporary BoltDB instance.
 *   Requires: Node.js >= 18, npm package "redis" (npm install redis)
 */

import { createClient } from "redis";
import { execSync, spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir, hostname } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = join(__dirname, "..");

let PASS = 0;
let FAIL = 0;
let TOTAL = 0;

const RED = "\x1b[0;31m";
const GREEN = "\x1b[0;32m";
const NC = "\x1b[0m";

function check(name, expected, actual) {
  TOTAL++;
  const ok = typeof actual !== 'undefined' && actual !== null && (
    expected === actual ||
    (expected instanceof Buffer && actual instanceof Buffer && expected.equals(actual)) ||
    (Array.isArray(expected) && Array.isArray(actual) &&
      expected.length === actual.length &&
      expected.every((e, i) => actual[i] === e || (Buffer.isBuffer(actual[i]) && Buffer.isBuffer(e) && e.equals(actual[i]))))
  );
  if (ok) {
    console.log(`  ${GREEN}PASS${NC} ${name}`);
    PASS++;
  } else {
    console.log(`  ${RED}FAIL${NC} ${name}`);
    console.log(`    Expected: ${JSON.stringify(expected)}`);
    console.log(`    Actual:   ${JSON.stringify(actual)}`);
    FAIL++;
  }
}

function checkBulk(name, expectedStr, actual) {
  TOTAL++;
  const ok = actual !== null && String(actual) === expectedStr;
  if (ok) {
    console.log(`  ${GREEN}PASS${NC} ${name}`);
    PASS++;
  } else {
    console.log(`  ${RED}FAIL${NC} ${name}`);
    console.log(`    Expected: ${expectedStr}`);
    console.log(`    Actual:   ${actual !== null ? String(actual) : "null"}`);
    FAIL++;
  }
}

function checkNil(name, actual) {
  TOTAL++;
  if (actual === null) {
    console.log(`  ${GREEN}PASS${NC} ${name}`);
    PASS++;
  } else {
    console.log(`  ${RED}FAIL${NC} ${name} — expected null, got ${JSON.stringify(actual)}`);
    FAIL++;
  }
}

function checkErr(name, expectedSubstr, fn) {
  TOTAL++;
  fn().then(() => {
    console.log(`  ${RED}FAIL${NC} ${name} — expected error, got none`);
    FAIL++;
  }, (err) => {
    const msg = String(err.message || err);
    if (msg.includes(expectedSubstr)) {
      console.log(`  ${GREEN}PASS${NC} ${name}`);
      PASS++;
    } else {
      console.log(`  ${RED}FAIL${NC} ${name}`);
      console.log(`    Expected error containing: ${expectedSubstr}`);
      console.log(`    Got: ${msg}`);
      FAIL++;
    }
  });
}

function section(title) {
  console.log();
  console.log("=".repeat(60));
  console.log(title);
  console.log("=".repeat(60));
}

async function test_strings(r) {
  section("STRINGS");
  check("PING", "PONG", await r.ping());
  checkBulk("ECHO", "hello", await r.echo("hello"));

  await r.set("js:str", "value1");
  checkBulk("SET/GET", "value1", await r.get("js:str"));
  check("STRLEN", 6, await r.strLen("js:str"));
  check("APPEND", 15, await r.append("js:str", "_appended"));
  checkBulk("GET after APPEND", "value1_appended", await r.get("js:str"));
  await r.del("js:str");
  checkNil("GET nonexistent", await r.get("js:str"));

  await r.mSet({ "js:m1": "a", "js:m2": "b" });
  const mget = await r.mGet(["js:m1", "js:m2"]);
  check("MGET", 2, mget ? mget.length : 0);
  checkBulk("MGET[0]", "a", mget ? mget[0] : null);
  checkBulk("MGET[1]", "b", mget ? mget[1] : null);
  await r.del(["js:m1", "js:m2"]);

  await r.set("js:incr", "10");
  check("INCR", 11, await r.incr("js:incr"));
  check("INCRBY", 15, await r.incrBy("js:incr", 4));
  check("DECR", 14, await r.decr("js:incr"));
  check("DECRBY", 10, await r.decrBy("js:incr", 4));
  await r.del("js:incr");

  await r.set("js:float", "1.5");
  checkBulk("INCRBYFLOAT", "3", String(await r.incrByFloat("js:float", 1.5)));
  await r.del("js:float");

  check("SETNX new", true, Boolean(await r.setNX("js:setnx", "first")));
  check("SETNX existing", false, Boolean(await r.setNX("js:setnx", "second")));
  checkBulk("GETSET", "first", await r.getSet("js:setnx", "replaced"));
  checkBulk("GET after GETSET", "replaced", await r.get("js:setnx"));
  await r.del("js:setnx");

  await r.set("js:range", "abcdefgh");
  check("GETRANGE", "cde", await r.getRange("js:range", 2, 4));
  check("SETRANGE", 8, await r.setRange("js:range", 2, "XYZ"));
  checkBulk("GET after SETRANGE", "abXYZfgh", await r.get("js:range"));
  await r.del("js:range");
}

async function test_lists(r) {
  section("LISTS");
  check("LPUSH", 2, await r.lPush("js:list", ["b", "a"]));
  check("RPUSH", 4, await r.rPush("js:list", ["c", "d"]));
  check("LLEN", 4, await r.lLen("js:list"));
  check("LRANGE", ["a", "b", "c", "d"], await r.lRange("js:list", 0, -1));
  checkBulk("LPOP", "a", await r.lPop("js:list"));
  checkBulk("RPOP", "d", await r.rPop("js:list"));
  check("LLEN after pop", 2, await r.lLen("js:list"));
  checkBulk("LINDEX", "c", await r.lIndex("js:list", 1));
  checkNil("LINDEX out of range", await r.lIndex("js:list", 999));
  await r.lSet("js:list", 0, "modified");
  checkBulk("LSET", "modified", await r.lIndex("js:list", 0));
  await r.lPush("js:list", ["x", "x", "x"]);
  check("LREM", 3, await r.lRem("js:list", 3, "x"));
  check("LRANGE after LREM", ["modified", "c"], await r.lRange("js:list", 0, -1));
  await r.rPush("js:trim", ["a", "b", "c", "d"]);
  await r.lTrim("js:trim", 1, 2);
  check("LTRIM", ["b", "c"], await r.lRange("js:trim", 0, -1));
  await r.del("js:trim");
  await r.rPush("js:len", ["a", "b", "c"]);
  check("LLEN non-empty", 3, await r.lLen("js:len"));
  await r.del("js:len");
  await r.rPush("js:rpoplpush", ["a", "b", "c"]);
  checkBulk("RPOPLPUSH", "c", await r.rPopLPush("js:rpoplpush", "js:rpoplpush_dest"));
  check("LRANGE rpoplpush src", ["a", "b"], await r.lRange("js:rpoplpush", 0, -1));
  await r.del(["js:rpoplpush", "js:rpoplpush_dest"]);

  checkNil("BLPOP timeout", await r.blPop(["js:bl_empty"], 1));
  checkNil("BRPOP timeout", await r.brPop(["js:br_empty"], 1));
  await r.rPush("js:bldata", "val1", "val2");
  const blResult = await r.blPop(["js:bldata"], 1);
  check("BLPOP with data", "js:bldata", blResult ? blResult.key : null);
  checkBulk("BLPOP value", "val1", blResult ? blResult.element : null);
  await r.del("js:bldata");

  await r.rPush("js:blm", ["a", "b", "c"]);
  const blm = await r.sendCommand(["BLMPOP", "1", "1", "js:blm", "LEFT", "COUNT", "2"]);
  check("BLMPOP key", "js:blm", blm ? blm[0] : null);
  check("BLMPOP elements", ["a", "b"], blm ? blm[1] : null);
  await r.del("js:blm");
}

async function test_hashes(r) {
  section("HASHES");
  await r.hSet("js:hash", "field1", "val1");
  checkBulk("HGET", "val1", await r.hGet("js:hash", "field1"));
  check("HEXISTS", true, Boolean(await r.hExists("js:hash", "field1")));
  check("HEXISTS missing", false, Boolean(await r.hExists("js:hash", "nope")));
  check("HLEN", 1, await r.hLen("js:hash"));
  check("HDEL", 1, await r.hDel("js:hash", "field1"));
  check("HLEN after DEL", 0, await r.hLen("js:hash"));
  await r.del("js:hash");

  await r.hSet("js:hmulti", { f1: "a", f2: "b" });
  check("HGETALL", 2, Object.keys(await r.hGetAll("js:hmulti")).length);
  checkBulk("HGETALL f1", "a", (await r.hGetAll("js:hmulti"))["f1"]);
  checkBulk("HGETALL f2", "b", (await r.hGetAll("js:hmulti"))["f2"]);
  await r.hSet("js:hkeys", { k1: "v1", k2: "v2", k3: "v3" });
  check("HKEYS", 3, (await r.hKeys("js:hkeys")).length);
  check("HVALS", 3, (await r.hVals("js:hkeys")).length);
  await r.del("js:hkeys");

  check("HINCRBY", 5, await r.hIncrBy("js:hicr", "counter", 5));
  check("HINCRBY again", 8, await r.hIncrBy("js:hicr", "counter", 3));
  check("HSTRLEN", 1, await r.hStrLen("js:hicr", "counter"));
  await r.del("js:hicr");

  check("HSETNX new", true, Boolean(await r.hSetNX("js:hnx", "f1", "x")));
  check("HSETNX existing", false, Boolean(await r.hSetNX("js:hnx", "f1", "y")));
  await r.del("js:hnx");
}

async function test_sets(r) {
  section("SETS");
  check("SADD", 2, await r.sAdd("js:set", ["a", "b"]));
  check("SCARD", 2, await r.sCard("js:set"));
  check("SISMEMBER", true, Boolean(await r.sIsMember("js:set", "a")));
  check("SISMEMBER missing", false, Boolean(await r.sIsMember("js:set", "z")));
  check("SMEMBERS", 2, (await r.sMembers("js:set")).length);
  const spopResult = await r.sPop("js:set", 1);
  check("SPOP", 1, spopResult.length);
  const sremResult = await r.sRem("js:set", spopResult[0]);
  check("SREM after SPOP", 0, sremResult);
  check("SCARD after SREM", 1, await r.sCard("js:set"));
  await r.del("js:set");

  await r.sAdd("js:sa", ["a", "b", "c"]);
  await r.sAdd("js:sb", ["b", "c", "d"]);
  check("SINTER", ["b", "c"], (await r.sInter(["js:sa", "js:sb"])).sort());
  check("SUNION", 4, (await r.sUnion(["js:sa", "js:sb"])).length);
  check("SDIFF", ["a"], await r.sDiff(["js:sa", "js:sb"]));
  await r.del(["js:sa", "js:sb"]);
}

async function test_zsets(r) {
  section("SORTED SETS");
  check("ZADD", 2, await r.zAdd("js:z", [{ score: 1, value: "a" }, { score: 2, value: "b" }]));
  check("ZCARD", 2, await r.zCard("js:z"));
  check("ZRANGE", ["a", "b"], await r.zRange("js:z", 0, -1));
  check("ZSCORE", 2, await r.zScore("js:z", "b"));
  check("ZRANK", 0, await r.zRank("js:z", "a"));
  check("ZREM", 1, await r.zRem("js:z", "a"));
  check("ZCARD after ZREM", 1, await r.zCard("js:z"));

  await r.zAdd("js:z2", [{ score: 1, value: "x" }, { score: 5, value: "y" }, { score: 10, value: "z" }]);
  check("ZCOUNT", 2, await r.zCount("js:z2", 1, 6));
  check("ZRANGEBYSCORE", ["x", "y"], await r.zRangeByScore("js:z2", 1, 6));
  check("ZRANK b", 1, await r.zRank("js:z2", "y"));
  check("ZINCRBY", 6, await r.zIncrBy("js:z2", 1, "y"));
  await r.del(["js:z", "js:z2"]);

  await r.zAdd("js:za", [{ score: 1, value: "a" }, { score: 2, value: "b" }]);
  await r.zAdd("js:zb", [{ score: 1, value: "b" }, { score: 2, value: "c" }]);
  check("ZINTERSTORE", 1, await r.zInterStore("js:zout", ["js:za", "js:zb"]));
  await r.del(["js:za", "js:zb", "js:zout"]);
}

async function test_geo(r) {
  section("GEO");
  await r.geoAdd("js:geo", { longitude: 13.361389, latitude: 38.115556, member: "Palermo" });
  await r.geoAdd("js:geo", { longitude: 15.087269, latitude: 37.502669, member: "Catania" });
  check("GEOADD ok", true, await r.geoAdd("js:geo2", { longitude: 0, latitude: 0, member: "origin" }) > 0);
  const dist = parseFloat(await r.geoDist("js:geo", "Palermo", "Catania", "m"));
  const distOk = Math.abs(dist - 166274.1516) < 200;
  if (distOk) { PASS++; } else { FAIL++; }
  TOTAL++;
  console.log(`  ${distOk ? GREEN + "PASS" : RED + "FAIL"}${NC} GEODIST (got ${dist.toFixed(4)}, expected ~166274.1516)`);
  const geoPosResults = await r.geoPos("js:geo", ["Palermo", "Catania"]);
  check("GEOPOS", 2, geoPosResults.length);
  try {
    const georadius = await r.sendCommand(["GEORADIUS", "js:geo", "15", "37", "200", "km"]);
    check("GEORADIUS", 2, georadius.length);
  } catch (e) {
    console.log(`  ${RED}FAIL${NC} GEORADIUS — ${e.message}`);
    FAIL++; TOTAL++;
  }
  try {
    const stored = await r.sendCommand(["GEORADIUS", "js:geo", "15", "37", "200", "km", "STORE", "js:geo_dst"]);
    check("GEORADIUS STORE", 2, stored);
    check("GEORADIUS STORE zset", 2, await r.zCard("js:geo_dst"));
  } catch (e) {
    console.log(`  ${RED}FAIL${NC} GEORADIUS STORE — ${e.message}`);
    FAIL++; TOTAL++;
  }
  await r.del(["js:geo", "js:geo2", "js:geo_dst"]);
}

async function test_streams(r) {
  section("STREAMS");
  try {
    const sid = await r.xAdd("js:stream", "*", { foo: "bar", num: "42" });
    check("XADD ok", true, typeof sid === "string" && sid.length > 0);
  } catch (e) {
    console.log(`  ${RED}FAIL${NC} XADD — ${e.message}`);
    FAIL++; TOTAL++;
  }
  try {
    const len = await r.xLen("js:stream");
    check("XLEN", 1, len);
  } catch (e) {
    console.log(`  ${RED}FAIL${NC} XLEN — ${e.message}`);
    FAIL++; TOTAL++;
  }
  try {
    const range = await r.xRange("js:stream", "-", "+");
    check("XRANGE", 1, range.length);
  } catch (e) {
    console.log(`  ${RED}FAIL${NC} XRANGE — ${e.message}`);
    FAIL++; TOTAL++;
  }
  await r.del("js:stream");
}

async function test_pubsub(r) {
  section("PUBSUB");
  const sub = createClient({ url: r.options?.url || "redis://127.0.0.1:16379" });
  await sub.connect();
  const messages = [];
  await sub.subscribe("js:ch", (msg) => messages.push(msg));
  await new Promise(r => setTimeout(r, 100));
  check("PUBLISH", 1, await r.publish("js:ch", "hello"));
  await new Promise(r => setTimeout(r, 200));
  check("SUBSCRIBE message", 1, messages.length);
  checkBulk("SUBSCRIBE content", "hello", messages[0]);
  await sub.unsubscribe("js:ch");
  await sub.quit();

  // Sharded PubSub (SPUBLISH / SSUBSCRIBE / smessage)
  const ssub = createClient({ url: r.options?.url || "redis://127.0.0.1:16379" });
  await ssub.connect();
  const shardMessages = [];
  await ssub.sSubscribe("js:sch", (msg) => shardMessages.push(msg));
  await new Promise(r => setTimeout(r, 100));
  check("SPUBLISH", 1, await r.sendCommand(["SPUBLISH", "js:sch", "shard-hello"]));
  await new Promise(r => setTimeout(r, 200));
  check("SSUBSCRIBE message", 1, shardMessages.length);
  checkBulk("smessage content", "shard-hello", shardMessages[0]);
  await ssub.sUnsubscribe("js:sch");
  await ssub.quit();
}

async function test_keys(r) {
  section("KEYS");
  await r.set("js:k_a", "1");
  await r.set("js:k_b", "2");
  await r.set("js:k_c", "3");
  check("EXISTS", 3, await r.exists(["js:k_a", "js:k_b", "js:k_c"]));
  check("EXISTS missing", 0, await r.exists(["js:nonexistent"]));
  check("TYPE string", "string", await r.type("js:k_a"));
  check("DEL", 2, await r.del(["js:k_a", "js:k_b"]));
  check("EXISTS after DEL", 1, await r.exists(["js:k_c"]));
  await r.expire("js:k_c", 10);
  check("TTL", true, (await r.ttl("js:k_c")) > 0);
  await r.persist("js:k_c");
  check("TTL after PERSIST", -1, await r.ttl("js:k_c"));
  await r.del("js:k_c");
}

async function test_transactions(r) {
  section("TRANSACTIONS");
  const multi = r.multi();
  multi.set("js:tx_a", "tx_val");
  multi.get("js:tx_a");
  multi.incr("js:tx_counter");
  const results = await multi.exec();
  check("MULTI EXEC count", 3, results.length);
  check("MULTI SET", "OK", results[0]);
  check("MULTI GET", "tx_val", results[1]);
  check("MULTI INCR", 1, results[2]);
  await r.del(["js:tx_a", "js:tx_counter"]);
}

async function test_wrongtype(r) {
  section("WRONGTYPE");
  await r.set("js:wt", "string_val");
  checkErr("LLEN on string", "WRONGTYPE", () => r.lLen("js:wt"));
  checkErr("LPOP on string", "WRONGTYPE", () => r.lPop("js:wt"));
  checkErr("SADD on string", "WRONGTYPE", () => r.sAdd("js:wt", "m"));
  checkErr("ZADD on string", "WRONGTYPE", () => r.zAdd("js:wt", [{ score: 1, value: "x" }]));
  checkErr("HSET on string", "WRONGTYPE", () => r.hSet("js:wt", "f", "v"));
  checkErr("XADD on string", "WRONGTYPE", () => r.xAdd("js:wt", "*", { f: "v" }));
  await r.del("js:wt");
}

async function test_server(r) {
  section("SERVER");
  const info = await r.info();
  check("INFO", true, info && info.length > 0);
  const dbsize = await r.dbSize();
  check("DBSIZE", true, typeof dbsize === "number");

  // RESET
  await r.sendCommand(["MULTI"]);
  await r.sendCommand(["SET", "js:rst_q", "queued"]);
  const reset = await r.sendCommand(["RESET"]);
  check("RESET", "RESET", reset);
  const after = await r.get("js:rst_q");
  checkNil("RESET discards MULTI", after);

  // WAITAOF [0, 0]
  const waitaof = await r.sendCommand(["WAITAOF", "0", "1", "100"]);
  check("WAITAOF [0,0]", [0, 0], waitaof);

  // MODULE LIST empty
  const mods = await r.sendCommand(["MODULE", "LIST"]);
  check("MODULE LIST empty", 0, mods.length);

  // FAILOVER checks connected replicas before interpreting TO options.
  try {
    await r.sendCommand(["FAILOVER"]);
    check("FAILOVER errors", false, true);
  } catch (e) {
    check("FAILOVER errors", true, String(e.message).includes("FAILOVER requires connected replicas"));
  }
}

async function test_bitmap_edge(r) {
  section("BITMAP EDGE");
  await r.sendCommand(["DEL", "nd:bf", "nd:bf2", "nd:bf3"]);
  await r.sendCommand(["BITFIELD", "nd:bf", "SET", "u8", "#0", "200", "SET", "u8", "#1", "100"]);
  const res = (await r.sendCommand(["BITFIELD", "nd:bf", "GET", "u8", "#0", "GET", "u8", "#1"])).map(Number);
  check("BITFIELD #N width offsets", [200, 100], res);
  const r2 = await r.sendCommand(["BITFIELD", "nd:bf2", "OVERFLOW", "FAIL", "SET", "u8", "0", "300"]);
  check("OVERFLOW FAIL on SET returns nil", [null], r2);
  await r.sendCommand(["BITFIELD", "nd:bf3", "OVERFLOW", "FAIL", "SET", "u8", "0", "300"]);
  check("all-FAIL creates missing key", 1, await r.sendCommand(["EXISTS", "nd:bf3"]));
  check("all-FAIL zero-filled", 0, Number((await r.sendCommand(["BITFIELD", "nd:bf3", "GET", "u8", "0"]))[0]));
  await r.sendCommand(["DEL", "nd:bf", "nd:bf2", "nd:bf3"]);
}

async function test_command_keyflags(r) {
  section("COMMAND GETKEYSANDFLAGS");
  const j = (x) => JSON.stringify(x);
  check("GETKEYS SINTERSTORE", '["d","a","b"]',
    j(await r.sendCommand(["COMMAND", "GETKEYS", "SINTERSTORE", "d", "a", "b"])));
  check("GKF SET", '[["k",["OW","update"]]]',
    j(await r.sendCommand(["COMMAND", "GETKEYSANDFLAGS", "SET", "k", "v"])));
  check("GKF SET GET", '[["k",["RW","access","update"]]]',
    j(await r.sendCommand(["COMMAND", "GETKEYSANDFLAGS", "SET", "k", "v", "GET"])));
  check("GKF LMOVE", '[["s",["RW","access","delete"]],["d",["RW","insert"]]]',
    j(await r.sendCommand(["COMMAND", "GETKEYSANDFLAGS", "LMOVE", "s", "d", "LEFT", "RIGHT"])));
  check("GKF STRLEN no behavior", '[["k",["RO"]]]',
    j(await r.sendCommand(["COMMAND", "GETKEYSANDFLAGS", "STRLEN", "k"])));
}

async function test_config_cluster(r) {
  section("CONFIG / CLUSTER edges");
  await r.sendCommand(["CONFIG", "SET", "slowlog-log-slower-than", "100"]);
  const val = await r.sendCommand(["CONFIG", "GET", "slowlog-log-slower-than"]);
  check("CONFIG SET/GET runtime", true, JSON.stringify(val).includes("100"));
  try {
    await r.sendCommand(["CONFIG", "REWRITE"]);
    check("CONFIG REWRITE without config file errors", false, true);
  } catch (e) {
    check("CONFIG REWRITE without config file errors", true, String(e.message).includes("without a config file"));
  }
  try {
    await r.sendCommand(["CLUSTER", "REPLICAS", "x"]);
    check("CLUSTER disabled on standalone", false, true);
  } catch (e) {
    check("CLUSTER disabled on standalone", true, String(e.message).includes("cluster support disabled"));
  }
}

async function test_acl(r, port) {
  section("ACL");
  check("WHOAMI default", "default", await r.sendCommand(["ACL", "WHOAMI"]));
  check("SETUSER alice", "OK", await r.sendCommand(["ACL", "SETUSER", "alice", "on", ">pw", "~*", "+@all"]));
  const users = await r.sendCommand(["ACL", "USERS"]);
  check("USERS contains alice", true, users.includes("alice"));
  await r.sendCommand(["ACL", "SETUSER", "bob", "on", ">pw", "~read:*", "+get", "+acl|whoami"]);
  // 连接池下显式 AUTH 是 per-connection 状态；用 username/password 让每个连接自动认证。
  const rb = createClient({ url: `redis://127.0.0.1:${port}`, username: "bob", password: "pw" });
  await rb.connect();
  try {
    check("bob WHOAMI", "bob", await rb.sendCommand(["ACL", "WHOAMI"]));
    checkNil("bob GET within pattern", await rb.sendCommand(["GET", "read:1"]));
    try {
      await rb.sendCommand(["SET", "read:1", "x"]);
      check("bob SET denied (no +set)", false, true);
    } catch (e) {
      check("bob SET denied (no +set)", true, String(e.message).includes("NOPERM"));
    }
    try {
      await rb.sendCommand(["GET", "other:1"]);
      check("bob key outside pattern denied", false, true);
    } catch (e) {
      check("bob key outside pattern denied", true, String(e.message).includes("NOPERM"));
    }
  } finally {
    try { await rb.quit(); } catch {}
  }
  check("DELUSER alice", 1, await r.sendCommand(["ACL", "DELUSER", "alice"]));
  check("DELUSER bob", 1, await r.sendCommand(["ACL", "DELUSER", "bob"]));
  check("DELUSER missing", 0, await r.sendCommand(["ACL", "DELUSER", "bob"]));
}

function nodeInfoField(info, field) {
  for (const line of info.split("\n")) {
    const trimmed = line.trim();
    if (trimmed.startsWith(field + ":")) {
      return trimmed.slice(field.length + 1);
    }
  }
  return null;
}

async function expectNodeReject(name, substr, fn) {
  TOTAL++;
  try {
    await fn();
    console.log(`  ${RED}FAIL${NC} ${name} — expected error, got none`);
    FAIL++;
  } catch (e) {
    const msg = String(e.message || e);
    if (msg.includes(substr)) {
      console.log(`  ${GREEN}PASS${NC} ${name}`);
      PASS++;
    } else {
      console.log(`  ${RED}FAIL${NC} ${name}`);
      console.log(`    Expected error containing: ${substr}`);
      console.log(`    Got: ${msg}`);
      FAIL++;
    }
  }
}

async function test_r2a_maxmemory_save_lua(r) {
  section("R2A MAXMEMORY / SAVE / APPENDONLY / LUA");

  // save 默认值/规范化/校验
  let cfg = await r.sendCommand(["CONFIG", "GET", "save"]);
  check("default save", "3600 1 300 100 60 10000", cfg[1]);
  check("CONFIG SET save canonical", "OK", await r.sendCommand(["CONFIG", "SET", "save", "900 1"]));
  cfg = await r.sendCommand(["CONFIG", "GET", "save"]);
  check("CONFIG GET save canonical", "900 1", cfg[1]);
  await expectNodeReject("CONFIG SET save invalid", "Invalid save parameters",
    () => r.sendCommand(["CONFIG", "SET", "save", "bad"]));
  cfg = await r.sendCommand(["CONFIG", "GET", "save"]);
  check("save unchanged after invalid", "900 1", cfg[1]);
  await r.sendCommand(["CONFIG", "SET", "save", "3600 1 300 100 60 10000"]);

  // appendonly：AOF 未实现，yes 明确报错
  await expectNodeReject("CONFIG SET appendonly yes rejected", "not supported",
    () => r.sendCommand(["CONFIG", "SET", "appendonly", "yes"]));
  let appendOnly = await r.sendCommand(["CONFIG", "GET", "appendonly"]);
  check("appendonly remains no", "no", appendOnly[1]);
  check("CONFIG SET appendonly no", "OK", await r.sendCommand(["CONFIG", "SET", "appendonly", "no"]));

  // SAVE/BGSAVE/LASTSAVE + INFO persistence
  await r.set("nd:r2:save", "v");
  const beforeInfo = await r.info("persistence");
  const savesBefore = Number(nodeInfoField(beforeInfo, "rdb_saves"));
  check("SAVE", "OK", await r.sendCommand(["SAVE"]));
  const info = await r.info("persistence");
  for (const field of [
    "rdb_changes_since_last_save", "rdb_bgsave_in_progress", "rdb_last_save_time",
    "rdb_last_bgsave_status", "rdb_last_bgsave_time_sec", "rdb_current_bgsave_time_sec",
    "rdb_saves",
  ]) {
    check(`INFO persistence has ${field}`, true, nodeInfoField(info, field) !== null);
  }
  check("SAVE clears dirty", "0", nodeInfoField(info, "rdb_changes_since_last_save"));
  check("SAVE increments rdb_saves", true, Number(nodeInfoField(info, "rdb_saves")) >= savesBefore + 1);
  check("LASTSAVE valid", true, Number(await r.sendCommand(["LASTSAVE"])) > 0);
  const savesBeforeBg = Number(nodeInfoField(info, "rdb_saves"));
  check("BGSAVE", "Background saving started", await r.sendCommand(["BGSAVE"]));
  let bgInfo = "";
  let bgOk = false;
  const t0 = Date.now();
  while (Date.now() - t0 < 5000) {
    bgInfo = await r.info("persistence");
    if (nodeInfoField(bgInfo, "rdb_bgsave_in_progress") === "0" &&
        Number(nodeInfoField(bgInfo, "rdb_saves")) >= savesBeforeBg + 1) {
      bgOk = true;
      break;
    }
    await new Promise(res => setTimeout(res, 50));
  }
  check("BGSAVE completed (INFO)", true, bgOk);
  check("BGSAVE status ok", "ok", nodeInfoField(bgInfo, "rdb_last_bgsave_status"));
  await expectNodeReject("BGSAVE invalid arg", "syntax error",
    () => r.sendCommand(["BGSAVE", "FOO"]));
  await r.del("nd:r2:save");

  // maxmemory/noeviction
  await r.set("nd:r2:oom", "kept");
  check("CONFIG SET maxmemory 1", "OK", await r.sendCommand(["CONFIG", "SET", "maxmemory", "1"]));
  await expectNodeReject("OOM SET rejected", "OOM command not allowed",
    () => r.set("nd:r2:oom2", "v"));
  checkBulk("GET allowed under OOM", "kept", await r.get("nd:r2:oom"));
  check("DEL allowed under OOM", 1, await r.del("nd:r2:oom"));
  check("CONFIG SET maxmemory 0", "OK", await r.sendCommand(["CONFIG", "SET", "maxmemory", "0"]));
  check("SET works after OOM reset", "OK", await r.set("nd:r2:oom3", "v"));
  await r.del("nd:r2:oom3");

  // Lua / SCRIPT / FUNCTION
  const key = "nd:r2:lua";
  check("EVAL integer", 1, await r.sendCommand(["EVAL", "return 1", "0"]));
  checkBulk("EVAL string", "hello", await r.sendCommand(["EVAL", "return 'hello'", "0"]));
  checkNil("EVAL false RESP2 nil", await r.sendCommand(["EVAL", "return false", "0"]));
  checkNil("EVAL nil RESP2 nil", await r.sendCommand(["EVAL", "return nil", "0"]));
  checkNil("EVAL redis.call missing GET", await r.sendCommand(["EVAL", "return redis.call('GET','nd:r2:missing')", "0"]));
  check("EVAL KEYS/ARGV", '["mykey","myarg"]',
    JSON.stringify(await r.sendCommand(["EVAL", "return {KEYS[1],ARGV[1]}", "1", "mykey", "myarg"])));
  check("EVAL redis.call SET", "OK",
    await r.sendCommand(["EVAL", "return redis.call('SET',KEYS[1],ARGV[1])", "1", key, "lv"]));
  checkBulk("EVAL redis.call GET", "lv",
    await r.sendCommand(["EVAL", "return redis.call('GET',KEYS[1])", "1", key]));
  const sha = await r.sendCommand(["SCRIPT", "LOAD", "return redis.call('GET', KEYS[1])"]);
  check("SCRIPT LOAD sha length", 40, sha.length);
  check("SCRIPT EXISTS", "[1]", JSON.stringify(await r.sendCommand(["SCRIPT", "EXISTS", sha])));
  checkBulk("EVALSHA", "lv", await r.sendCommand(["EVALSHA", sha, "1", key]));
  const lib = "#!lua name=nd_r2_lib\nredis.register_function('nd_r2_echo', function(keys, args) return {keys[1], args[1]} end)";
  check("FUNCTION LOAD", "nd_r2_lib", await r.sendCommand(["FUNCTION", "LOAD", lib]));
  check("FCALL", '["nd:r2:fc","arg"]',
    JSON.stringify(await r.sendCommand(["FCALL", "nd_r2_echo", "1", "nd:r2:fc", "arg"])));
  const fnList = JSON.stringify(await r.sendCommand(["FUNCTION", "LIST"]));
  check("FUNCTION LIST contains function", true, fnList.includes("nd_r2_echo"));
  await r.del(key);
}

async function test_r2b_tracking_resp3(r, port) {
  section("R2B CLIENT TRACKING (RESP3 PUSH)");
  const sleep = ms => new Promise(res => setTimeout(res, ms));
  const waitEvent = async (events, key, timeoutMs) => {
    const t0 = Date.now();
    while (Date.now() - t0 < timeoutMs) {
      if (events.includes(key)) return true;
      await sleep(20);
    }
    return events.includes(key);
  };

  const tracker = createClient({
    socket: { host: "127.0.0.1", port },
    RESP: 3,
    emitInvalidate: true,
  });
  const events = [];
  tracker.on("invalidate", k => events.push(k === null ? null : String(k)));
  await tracker.connect();
  let target = null;
  try {
    // ON → OFF → PING 模式切换
    for (let i = 0; i < 2; i++) {
      check("TRACKING OFF", "OK", await tracker.sendCommand(["CLIENT", "TRACKING", "OFF"]));
      check("TRACKING ON", "OK", await tracker.sendCommand(["CLIENT", "TRACKING", "ON"]));
      check("PING after TRACKING OFF", "PONG", await tracker.ping());
    }

    const key = "nd:r2:tr:key";
    const ttlKey = "nd:r2:tr:ttl";
    await r.set(key, "v1");
    checkBulk("tracked GET", "v1", await tracker.get(key));
    const clientsInfo = await r.info("clients");
    check("INFO clients tracking_clients>0", true,
      /tracking_clients:[1-9][0-9]*/.test(clientsInfo));
    const statsInfo = await r.info("stats");
    for (const field of [
      "tracking_total_keys", "tracking_total_items", "tracking_total_prefixes",
      "tracking_backpressure_closed", "tracking_table_evictions",
    ]) {
      check(`INFO stats has ${field}`, true, statsInfo.includes(field + ":"));
    }
    events.length = 0;
    await r.set(key, "v2");
    check("invalidate push on SET", true, await waitEvent(events, key, 2000));

    await r.set(ttlKey, "v", { PX: 1000 });
    checkBulk("tracked TTL GET", "v", await tracker.get(ttlKey));
    check("invalidate push on TTL expiry", true, await waitEvent(events, ttlKey, 4000));

    // BCAST NOLOOP
    events.length = 0;
    check("TRACKING ON BCAST NOLOOP", "OK",
      await tracker.sendCommand(["CLIENT", "TRACKING", "ON", "BCAST", "NOLOOP"]));
    const ti = await tracker.sendCommand(["CLIENT", "TRACKINGINFO"]);
    check("TRACKINGINFO bcast flag", true, Array.isArray(ti.flags) && ti.flags.includes("bcast"));
    const selfKey = "nd:r2:tr:self";
    await tracker.set(selfKey, "self");
    await sleep(200);
    check("BCAST NOLOOP no self invalidate", false, events.includes(selfKey));
    await r.set(selfKey, "other");
    check("BCAST NOLOOP other invalidate", true, await waitEvent(events, selfKey, 2000));

    // OPTIN
    events.length = 0;
    check("TRACKING OFF (for OPTIN)", "OK", await tracker.sendCommand(["CLIENT", "TRACKING", "OFF"]));
    check("TRACKING ON OPTIN", "OK", await tracker.sendCommand(["CLIENT", "TRACKING", "ON", "OPTIN"]));
    const optNo = "nd:r2:tr:opt:no";
    const optYes = "nd:r2:tr:opt:yes";
    await r.set(optNo, "v1");
    checkBulk("OPTIN GET without CACHING YES", "v1", await tracker.get(optNo));
    await r.set(optNo, "v2");
    await sleep(200);
    check("OPTIN without CACHING YES no push", false, events.includes(optNo));
    check("CLIENT CACHING YES", "OK", await tracker.sendCommand(["CLIENT", "CACHING", "YES"]));
    await r.set(optYes, "v1");
    checkBulk("OPTIN GET with CACHING YES", "v1", await tracker.get(optYes));
    await r.set(optYes, "v2");
    check("OPTIN CACHING YES push", true, await waitEvent(events, optYes, 2000));

    // REDIRECT
    target = createClient({
      socket: { host: "127.0.0.1", port },
      RESP: 3,
      emitInvalidate: true,
    });
    const targetEvents = [];
    target.on("invalidate", k => targetEvents.push(k === null ? null : String(k)));
    await target.connect();
    const targetId = await target.sendCommand(["CLIENT", "ID"]);
    check("target CLIENT ID", true, typeof targetId === "number" && targetId > 0);
    events.length = 0;
    check("TRACKING OFF (for REDIRECT)", "OK", await tracker.sendCommand(["CLIENT", "TRACKING", "OFF"]));
    check("TRACKING ON REDIRECT", "OK",
      await tracker.sendCommand(["CLIENT", "TRACKING", "ON", "REDIRECT", String(targetId)]));
    check("CLIENT GETREDIR", targetId, await tracker.sendCommand(["CLIENT", "GETREDIR"]));
    const redirKey = "nd:r2:tr:redir";
    await r.set(redirKey, "v1");
    checkBulk("redirect reader GET", "v1", await tracker.get(redirKey));
    await r.set(redirKey, "v2");
    check("redirected invalidate reaches target", true,
      await waitEvent(targetEvents, redirKey, 2000));
    await sleep(150);
    check("redirect source does not receive", false, events.includes(redirKey));
    check("TRACKING OFF cleanup", "OK", await tracker.sendCommand(["CLIENT", "TRACKING", "OFF"]));
  } finally {
    try { await tracker.quit(); } catch {}
    if (target) { try { await target.quit(); } catch {} }
    await r.del(["nd:r2:tr:key", "nd:r2:tr:ttl", "nd:r2:tr:self",
      "nd:r2:tr:opt:no", "nd:r2:tr:opt:yes", "nd:r2:tr:redir"]);
  }
}

async function test_p1_lua_rdb_rss(r, port) {
  section("P1 LUA STAGE4 / RDB CONFIG / RSS INFO");

  // R3：管理命令/嵌套脚本拒绝；允许命令仍可用
  checkBulk("Lua pcall CONFIG rejected",
    "ERR This Redis command is not allowed from script",
    await r.sendCommand(["EVAL", "local rr = redis.pcall('CONFIG','GET','maxmemory'); return rr.err", "0"]));
  checkBulk("Lua nested EVAL rejected",
    "ERR This Redis command is not allowed from script",
    await r.sendCommand(["EVAL", "local rr = redis.pcall('EVAL','return 1','0'); return rr.err", "0"]));
  check("Lua PUBLISH allowed", 0,
    await r.sendCommand(["EVAL", "return redis.call('PUBLISH','nd:p1:ch','x')", "0"]));

  // R3：复制 API 常量/返回值；NONE/AOF 为 local-only（AOF 未实现，与 Redis 8.2.1 一致）
  check("Lua REPL constants", [3, 1, 2, 0],
    await r.sendCommand(["EVAL", "return {redis.REPL_ALL,redis.REPL_AOF,redis.REPL_REPLICA,redis.REPL_NONE}", "0"]));
  checkNil("Lua set_repl REPL_ALL nil",
    await r.sendCommand(["EVAL", "return redis.set_repl(redis.REPL_ALL)", "0"]));
  checkNil("Lua set_repl REPL_REPLICA nil",
    await r.sendCommand(["EVAL", "return redis.set_repl(redis.REPL_REPLICA)", "0"]));
  check("Lua replicate_commands", 1,
    await r.sendCommand(["EVAL", "return redis.replicate_commands()", "0"]));
  checkNil("Lua set_repl REPL_NONE nil",
    await r.sendCommand(["EVAL", "return redis.set_repl(redis.REPL_NONE)", "0"]));
  checkBulk("Lua set_repl REPL_NONE local SET", "OK",
    await r.sendCommand(["EVAL",
      "redis.set_repl(redis.REPL_NONE); return redis.call('SET','nd:lua:repl:none','v')", "0"]));
  checkBulk("Lua set_repl REPL_NONE local GET", "v", await r.get("nd:lua:repl:none"));
  checkNil("Lua set_repl REPL_AOF nil",
    await r.sendCommand(["EVAL", "return redis.set_repl(redis.REPL_AOF)", "0"]));
  checkBulk("Lua set_repl REPL_AOF local SET", "OK",
    await r.sendCommand(["EVAL",
      "redis.set_repl(redis.REPL_AOF); return redis.call('SET','nd:lua:repl:aof','v')", "0"]));
  checkBulk("Lua set_repl REPL_AOF local GET", "v", await r.get("nd:lua:repl:aof"));
  check("Lua replicate_commands after REPL_NONE", 1,
    await r.sendCommand(["EVAL", "redis.set_repl(redis.REPL_NONE); return redis.replicate_commands()", "0"]));
  checkBulk("Lua replicate_commands keeps REPL_NONE local SET", "OK",
    await r.sendCommand(["EVAL",
      "redis.set_repl(redis.REPL_NONE); redis.replicate_commands(); return redis.call('SET','nd:lua:repl:rc','v')",
      "0"]));
  checkBulk("Lua replicate_commands keeps REPL_NONE local GET", "v", await r.get("nd:lua:repl:rc"));
  await expectNodeReject("Lua set_repl invalid flags",
    "Invalid replication flags",
    () => r.sendCommand(["EVAL", "return redis.set_repl(99)", "0"]));
  await r.del(["nd:lua:repl:none", "nd:lua:repl:aof", "nd:lua:repl:rc"]);

  // R3：脚本内 ACL 继承 principal，拒绝文案为脚本专用
  await r.sendCommand(["ACL", "SETUSER", "nd_p1_lua", "on", ">pw",
    "~allowed:*", "&allowed:*", "+eval", "+get", "+set", "+publish"]);
  await r.sendCommand(["ACL", "SETUSER", "nd_p1_cmd", "on", ">pw", "~*", "&*", "+eval"]);
  const lu = createClient({ url: `redis://127.0.0.1:${port}`, username: "nd_p1_lua", password: "pw" });
  const cmdUser = createClient({ url: `redis://127.0.0.1:${port}`, username: "nd_p1_cmd", password: "pw" });
  await lu.connect();
  await cmdUser.connect();
  try {
    checkBulk("Lua ACL allowed key", "OK",
      await lu.sendCommand(["EVAL", "return redis.call('SET','allowed:p1','yes')", "0"]));
    checkBulk("Lua ACL key denied",
      "ERR ACL failure in script: No permissions to access a key",
      await lu.sendCommand(["EVAL", "local rr = redis.pcall('GET','denied:p1'); return rr.err", "0"]));
    checkBulk("Lua ACL channel denied",
      "ERR ACL failure in script: No permissions to access a channel",
      await lu.sendCommand(["EVAL", "local rr = redis.pcall('PUBLISH','denied:p1','x'); return rr.err", "0"]));
    checkBulk("Lua ACL command denied",
      "ERR ACL failure in script: User nd_p1_cmd has no permissions to run the 'set' command",
      await cmdUser.sendCommand(["EVAL", "local rr = redis.pcall('SET','x','y'); return rr.err", "0"]));
  } finally {
    try { await lu.quit(); } catch {}
    try { await cmdUser.quit(); } catch {}
    await r.del("allowed:p1");
    await r.sendCommand(["ACL", "DELUSER", "nd_p1_lua", "nd_p1_cmd"]);
  }

  // R5a/b：RDB 保留与启动恢复配置、INFO persistence 扩展计数
  let cfg = await r.sendCommand(["CONFIG", "GET", "max-rdb-snapshots"]);
  check("default max-rdb-snapshots", "0", cfg[1]);
  check("CONFIG SET max-rdb-snapshots", "OK",
    await r.sendCommand(["CONFIG", "SET", "max-rdb-snapshots", "2"]));
  cfg = await r.sendCommand(["CONFIG", "GET", "max-rdb-snapshots"]);
  check("CONFIG GET max-rdb-snapshots", "2", cfg[1]);
  for (const bad of ["-1", "not-a-number"]) {
    await expectNodeReject(`CONFIG SET max-rdb-snapshots invalid ${bad}`,
      "non-negative integer",
      () => r.sendCommand(["CONFIG", "SET", "max-rdb-snapshots", bad]));
  }
  cfg = await r.sendCommand(["CONFIG", "GET", "max-rdb-snapshots"]);
  check("max-rdb-snapshots unchanged after invalid", "2", cfg[1]);

  cfg = await r.sendCommand(["CONFIG", "GET", "load-latest-rdb"]);
  check("default load-latest-rdb", "off", cfg[1]);
  check("CONFIG SET load-latest-rdb canonical", "OK",
    await r.sendCommand(["CONFIG", "SET", "load-latest-rdb", "ON-STARTUP"]));
  cfg = await r.sendCommand(["CONFIG", "GET", "load-latest-rdb"]);
  check("CONFIG GET load-latest-rdb canonical", "on-startup", cfg[1]);
  await expectNodeReject("CONFIG SET load-latest-rdb invalid", "off, on-startup",
    () => r.sendCommand(["CONFIG", "SET", "load-latest-rdb", "bad"]));
  cfg = await r.sendCommand(["CONFIG", "GET", "load-latest-rdb"]);
  check("load-latest-rdb unchanged after invalid", "on-startup", cfg[1]);

  const persist = await r.info("persistence");
  for (const field of ["rdb_snapshots_pruned", "rdb_snapshot_prune_errors"]) {
    check(`INFO persistence has ${field}`, true, nodeInfoField(persist, field) !== null);
  }
  const beforePruned = Number(nodeInfoField(persist, "rdb_snapshots_pruned"));
  await r.sendCommand(["CONFIG", "SET", "max-rdb-snapshots", "1"]);
  check("SAVE #1 for retention", "OK", await r.sendCommand(["SAVE"]));
  check("SAVE #2 for retention", "OK", await r.sendCommand(["SAVE"]));
  const afterPruned = Number(nodeInfoField(await r.info("persistence"), "rdb_snapshots_pruned"));
  check("RDB retention prunes previous snapshot", true, afterPruned >= beforePruned + 1);
  await r.sendCommand(["CONFIG", "SET", "max-rdb-snapshots", "0"]);
  await r.sendCommand(["CONFIG", "SET", "load-latest-rdb", "off"]);

  // R4b：RSS 真实观测字段及来源标记（非 Linux 允许明确 unsupported）
  const mem = await r.info("memory");
  check("INFO memory used_memory_rss", true, nodeInfoField(mem, "used_memory_rss") !== null);
  check("INFO memory used_memory_rss_human", true, nodeInfoField(mem, "used_memory_rss_human") !== null);
  check("INFO memory mem_fragmentation_ratio", true, nodeInfoField(mem, "mem_fragmentation_ratio") !== null);
  const rssSource = nodeInfoField(mem, "used_memory_rss_source");
  check("INFO memory used_memory_rss_source valid", true,
    ["proc_statm", "unsupported", "error"].includes(rssSource));
  const rss = Number(nodeInfoField(mem, "used_memory_rss"));
  if (rssSource === "proc_statm") {
    check("INFO memory real RSS positive", true, rss > 0);
  } else {
    check("INFO memory RSS zero when unavailable", true, rss === 0);
  }

  // R4b：RSS 硬上限配置（maxmemory-resident / maxmemory-strict）
  cfg = await r.sendCommand(["CONFIG", "GET", "maxmemory-resident"]);
  check("default maxmemory-resident", "0", cfg[1]);
  cfg = await r.sendCommand(["CONFIG", "GET", "maxmemory-strict"]);
  check("default maxmemory-strict", "no", cfg[1]);
  try {
    check("CONFIG SET maxmemory-resident 1gb", "OK",
      await r.sendCommand(["CONFIG", "SET", "maxmemory-resident", "1gb"]));
    cfg = await r.sendCommand(["CONFIG", "GET", "maxmemory-resident"]);
    check("CONFIG GET maxmemory-resident normalized", "1073741824", cfg[1]);
    await expectNodeReject("CONFIG SET maxmemory-resident invalid", "memory value",
      () => r.sendCommand(["CONFIG", "SET", "maxmemory-resident", "bad"]));
    cfg = await r.sendCommand(["CONFIG", "GET", "maxmemory-resident"]);
    check("maxmemory-resident unchanged after invalid", "1073741824", cfg[1]);

    check("CONFIG SET maxmemory-strict YES", "OK",
      await r.sendCommand(["CONFIG", "SET", "maxmemory-strict", "YES"]));
    cfg = await r.sendCommand(["CONFIG", "GET", "maxmemory-strict"]);
    check("CONFIG GET maxmemory-strict normalized", "yes", cfg[1]);
    await expectNodeReject("CONFIG SET maxmemory-strict invalid", "no, yes",
      () => r.sendCommand(["CONFIG", "SET", "maxmemory-strict", "maybe"]));
    cfg = await r.sendCommand(["CONFIG", "GET", "maxmemory-strict"]);
    check("maxmemory-strict unchanged after invalid", "yes", cfg[1]);

    const memCap = await r.info("memory");
    for (const field of ["maxmemory_resident", "maxmemory_resident_human", "maxmemory_strict"]) {
      check(`INFO memory has ${field}`, true, nodeInfoField(memCap, field) !== null);
    }
  } finally {
    await r.sendCommand(["CONFIG", "SET", "maxmemory-resident", "0"]);
    await r.sendCommand(["CONFIG", "SET", "maxmemory-strict", "no"]);
  }
}

async function run_all(port) {
  const r = createClient({ url: `redis://127.0.0.1:${port}` });
  await r.connect();

  try {
    await test_strings(r);
    await test_lists(r);
    await test_hashes(r);
    await test_sets(r);
    await test_zsets(r);
    await test_geo(r);
    await test_streams(r);
    await test_pubsub(r);
    await test_keys(r);
    await test_transactions(r);
    await test_wrongtype(r);
    await test_server(r);
    await test_bitmap_edge(r);
    await test_command_keyflags(r);
    await test_config_cluster(r);
    await test_acl(r, port);
    await test_r2a_maxmemory_save_lua(r);
    await test_r2b_tracking_resp3(r, port);
    await test_p1_lua_rdb_rss(r, port);
  } finally {
    try { await r.quit(); } catch (e) { /* ignore quit errors */ }
  }

  console.log();
  console.log("=".repeat(60));
  console.log("  RESULTS");
  console.log("=".repeat(60));
  console.log(`  Total:  ${TOTAL}`);
  console.log(`  Pass:   ${PASS}`);
  console.log(`  Fail:   ${FAIL}`);
  console.log(`  Rate:   ${Math.floor(PASS * 100 / TOTAL)}%`);
  console.log();

  return FAIL === 0 ? 0 : 1;
}

function isPortAvailable(port) {
  try {
    execSync(`lsof -i :${port}`, { stdio: "pipe" });
    return false;
  } catch {
    return true;
  }
}

async function startBoltdb() {
  const dataDir = mkdtempSync(join(tmpdir(), "boltdb_node_"));
  let port = 19889;
  while (!isPortAvailable(port) && port < 19999) {
    port++;
  }

  const binary = join(dataDir, "boltDB");
  execSync(`go build -o ${binary} ./cmd/boltDB/`, {
    cwd: REPO_ROOT,
    stdio: "pipe",
  });

  const proc = spawn(binary, [`-addr=:${port}`, `-dir=${dataDir}`, "-log-level=ERROR"], {
    stdio: "ignore",
  });

  return { proc, dataDir, port };
}

async function main() {
  const args = process.argv.slice(2);
  let port = null;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === "--port" && i + 1 < args.length) {
      port = parseInt(args[i + 1], 10);
    }
  }

  let tempProc = null;
  let tempDir = null;

  if (port === null) {
    console.log("Starting temporary BoltDB instance...");
    try {
      const result = await startBoltdb();
      tempProc = result.proc;
      tempDir = result.dataDir;
      port = result.port;
    } catch (e) {
      console.error("FAILED to start BoltDB:", e.message);
      process.exit(1);
    }
    console.log(`BoltDB running on port ${port}`);
    await new Promise((r) => setTimeout(r, 1500));
  }

  try {
    const code = await run_all(port);
    process.exit(code);
  } finally {
    if (tempProc) {
      tempProc.kill();
      try { tempProc.kill("SIGKILL"); } catch {}
    }
    if (tempDir) {
      rmSync(tempDir, { recursive: true, force: true });
    }
  }
}

try {
  await main();
} catch (e) {
  console.error("FATAL:", e.message);
  process.exit(1);
}
