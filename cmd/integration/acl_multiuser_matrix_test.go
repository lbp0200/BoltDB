package integration

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/server"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/redis/go-redis/v9"
)

// aclMatrixServer 起一个隔离实例（带 PubSub 与 inline ACL 用户），用于多用户矩阵。
func startACLMatrixServer(t *testing.T, users []string) string {
	t.Helper()
	db, err := store.NewBotreonStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewBotreonStore: %v", err)
	}
	h := &server.Handler{
		Db:             db,
		Ctx:            context.Background(),
		PubSub:         store.NewPubSubManager(),
		ACLInlineUsers: users,
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = db.Close()
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = h.ServeTCP(listener) }()
	t.Cleanup(func() {
		_ = listener.Close()
		h.Shutdown()
		_ = db.Close()
	})
	return listener.Addr().String()
}

// aclReply 是 RESP2 原始回复（用于精确断言错误文本与事务顺序）。
type aclReply struct {
	kind  byte // '+', '-', ':', '$', '*'
	text  string
	num   int64
	elems []aclReply
	isNil bool
}

func (r aclReply) err() string {
	if r.kind != '-' {
		return ""
	}
	return r.text
}

func (r aclReply) str() string {
	if r.kind == '-' {
		return r.text
	}
	return r.text
}

// rawACLConn 是直连 RESP 客户端（go-redis 池化连接无法表达 AUTH 切换/RESET/连接关闭）。
type rawACLConn struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialRawACL(t *testing.T, addr string) *rawACLConn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &rawACLConn{conn: conn, r: bufio.NewReader(conn)}
}

func (c *rawACLConn) write(args ...string) {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write([]byte(b.String())); err != nil {
		return
	}
}

func (c *rawACLConn) read() (aclReply, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(8 * time.Second))
	line, err := c.r.ReadString('\n')
	if err != nil {
		return aclReply{}, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if line == "" {
		return aclReply{}, io.ErrUnexpectedEOF
	}
	kind := line[0]
	rest := line[1:]
	switch kind {
	case '+', '-':
		return aclReply{kind: kind, text: rest}, nil
	case ':':
		n, _ := strconv.ParseInt(rest, 10, 64)
		return aclReply{kind: kind, num: n}, nil
	case '$':
		n, _ := strconv.Atoi(rest)
		if n < 0 {
			return aclReply{kind: kind, isNil: true}, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(c.r, buf); err != nil {
			return aclReply{}, err
		}
		return aclReply{kind: kind, text: string(buf[:n])}, nil
	case '*':
		n, _ := strconv.Atoi(rest)
		if n < 0 {
			return aclReply{kind: kind, isNil: true}, nil
		}
		elems := make([]aclReply, 0, n)
		for range n {
			e, err := c.read()
			if err != nil {
				return aclReply{}, err
			}
			elems = append(elems, e)
		}
		return aclReply{kind: kind, elems: elems}, nil
	default:
		return aclReply{}, fmt.Errorf("unexpected RESP prefix %q", line)
	}
}

func (c *rawACLConn) do(t *testing.T, args ...string) aclReply {
	t.Helper()
	c.write(args...)
	r, err := c.read()
	if err != nil {
		t.Fatalf("read reply for %v: %v", args, err)
	}
	return r
}

func requireReplyErr(t *testing.T, r aclReply, want string) {
	t.Helper()
	if r.kind != '-' {
		t.Fatalf("want error containing %q, got kind=%c text=%q", want, r.kind, r.text)
	}
	if !strings.Contains(r.text, want) {
		t.Fatalf("want error containing %q, got %q", want, r.text)
	}
}

func requireReplyStr(t *testing.T, r aclReply, want string) {
	t.Helper()
	if r.kind == '-' || r.text != want {
		t.Fatalf("want %q, got kind=%c text=%q", want, r.kind, r.text)
	}
}

func requireReplyInt(t *testing.T, r aclReply, want int64) {
	t.Helper()
	if r.kind != ':' || r.num != want {
		t.Fatalf("want integer %d, got kind=%c num=%d text=%q", want, r.kind, r.num, r.text)
	}
}

// TestACLMatrixMultiUserCoexistence：多用户同时在线、规则互不影响、
// 同连接 AUTH 切换身份、RESET 回落 default、DELUSER 断开连接。
func TestACLMatrixMultiUserCoexistence(t *testing.T) {
	t.Parallel()
	addr := startACLMatrixServer(t, []string{
		"user default off",
		"user admin on >adminpw +@all ~* &*",
		"user rwa on >pwA ~app:* +get +set +del +ping",
		"user ror on >pwR ~app:* +get +ping",
		"user other on >pwO ~other:* +get +set +ping",
	})
	admin := dialRawACL(t, addr)
	requireReplyStr(t, admin.do(t, "AUTH", "admin", "adminpw"), "OK")

	// 三个用户同时在线，权限互不干扰。
	cA := dialRawACL(t, addr)
	requireReplyStr(t, cA.do(t, "AUTH", "rwa", "pwA"), "OK")
	cR := dialRawACL(t, addr)
	requireReplyStr(t, cR.do(t, "AUTH", "ror", "pwR"), "OK")
	cO := dialRawACL(t, addr)
	requireReplyStr(t, cO.do(t, "AUTH", "other", "pwO"), "OK")

	requireReplyStr(t, cA.do(t, "SET", "app:1", "v1"), "OK")
	requireReplyStr(t, cR.do(t, "GET", "app:1"), "v1")
	requireReplyErr(t, cR.do(t, "SET", "app:1", "v2"), "no permissions to run the 'set' command")
	requireReplyErr(t, cO.do(t, "GET", "app:1"), "NOPERM No permissions to access a key")
	requireReplyStr(t, cO.do(t, "SET", "other:1", "w1"), "OK")

	// 撤销 rwa 的 +set 不影响其他在线用户。
	requireReplyStr(t, admin.do(t, "ACL", "SETUSER", "rwa", "-set"), "OK")
	requireReplyErr(t, cA.do(t, "SET", "app:2", "x"), "no permissions to run the 'set' command")
	requireReplyStr(t, cR.do(t, "GET", "app:1"), "v1")
	requireReplyStr(t, cO.do(t, "SET", "other:2", "w2"), "OK")

	// 同连接 AUTH 切换身份：切到 other 后按 other 权限判定，切回 rwa 恢复。
	requireReplyStr(t, cA.do(t, "AUTH", "other", "pwO"), "OK")
	requireReplyStr(t, cA.do(t, "GET", "other:1"), "w1")
	requireReplyStr(t, cA.do(t, "SET", "other:3", "w3"), "OK")
	requireReplyErr(t, cA.do(t, "SET", "app:1", "x"), "NOPERM No permissions to access a key")
	requireReplyStr(t, cA.do(t, "AUTH", "rwa", "pwA"), "OK")
	requireReplyStr(t, cA.do(t, "GET", "app:1"), "v1")

	// RESET 回落到 default（off）→ 后续命令 NOAUTH。
	requireReplyStr(t, cA.do(t, "RESET"), "RESET")
	requireReplyErr(t, cA.do(t, "PING"), "NOAUTH")

	// DELUSER 断开该用户所有已连接客户端。
	if r := admin.do(t, "ACL", "GETUSER", "other"); r.kind != '*' || len(r.elems) == 0 {
		t.Fatalf("ACL GETUSER other = %+v", r)
	}
	requireReplyInt(t, admin.do(t, "ACL", "DELUSER", "other"), 1)
	cO.write("PING")
	if r, err := cO.read(); err == nil {
		t.Fatalf("connection of deleted user should be closed, got reply %+v", r)
	}
}

// TestACLMatrixSelectors：多 selector 用户跨 selector 并集、按命令与 key 分别判定。
func TestACLMatrixSelectors(t *testing.T) {
	t.Parallel()
	addr := startACLMatrixServer(t, []string{
		"user default off",
		"user admin on >adminpw +@all ~* &*",
		"user sel on >pw (+get +exists ~a:*) (+set +del ~b:*) +ping",
		"user overlap on >pw2 ~a:* ~b:* +get +set +ping",
	})
	admin := dialRawACL(t, addr)
	requireReplyStr(t, admin.do(t, "AUTH", "admin", "adminpw"), "OK")

	sel := dialRawACL(t, addr)
	requireReplyStr(t, sel.do(t, "AUTH", "sel", "pw"), "OK")
	// selector1: +get/+exists 限 a:*；selector2: +set/+del 限 b:*。
	requireReplyStr(t, sel.do(t, "SET", "b:1", "v"), "OK")
	requireReplyStr(t, sel.do(t, "GET", "a:1"), "")
	requireReplyInt(t, sel.do(t, "DEL", "b:1"), 1)
	// 交叉组合不被任何 selector 覆盖 → NOPERM。
	requireReplyErr(t, sel.do(t, "SET", "a:1", "v"), "no permissions to run the 'set' command")
	requireReplyErr(t, sel.do(t, "GET", "b:1"), "no permissions to run the 'get' command")
	requireReplyErr(t, sel.do(t, "EXISTS", "b:1"), "no permissions to run the 'exists' command")
	requireReplyErr(t, sel.do(t, "APPEND", "b:1", "x"), "no permissions to run the 'append' command")

	// 另一用户不受 sel 的 selector 影响。
	overlap := dialRawACL(t, addr)
	requireReplyStr(t, overlap.do(t, "AUTH", "overlap", "pw2"), "OK")
	requireReplyStr(t, overlap.do(t, "SET", "a:1", "ov"), "OK")
	requireReplyStr(t, overlap.do(t, "GET", "a:1"), "ov")

	// 追加第三个 selector 后 sel 获得 c:* 读权限。
	requireReplyStr(t, admin.do(t, "ACL", "SETUSER", "sel", "(+@read ~c:*)"), "OK")
	requireReplyStr(t, sel.do(t, "GET", "c:1"), "")
	requireReplyErr(t, sel.do(t, "SET", "c:1", "v"), "no permissions to run the 'set' command")
}

// TestACLMatrixChannelKeyCross：key/channel 模式交叉 + 多用户 Pub/Sub 投递隔离 +
// PUBSUB 自省按当前用户过滤。
func TestACLMatrixChannelKeyCross(t *testing.T) {
	t.Parallel()
	addr := startACLMatrixServer(t, []string{
		"user default off",
		"user admin on >adminpw +@all ~* &*",
		"user pubnews on >pw1 ~k1:* &news:* +set +get +publish +subscribe +psubscribe +pubsub +ping",
		"user pubsports on >pw2 ~k2:* &sports:* +set +get +publish +subscribe +psubscribe +pubsub +ping",
		"user reader on >pw3 &news:* +subscribe +psubscribe +ping",
	})
	pubNews := dialRawACL(t, addr)
	requireReplyStr(t, pubNews.do(t, "AUTH", "pubnews", "pw1"), "OK")
	pubSports := dialRawACL(t, addr)
	requireReplyStr(t, pubSports.do(t, "AUTH", "pubsports", "pw2"), "OK")
	reader := dialRawACL(t, addr)
	requireReplyStr(t, reader.do(t, "AUTH", "reader", "pw3"), "OK")

	// key 与 channel 权限互不混用。
	requireReplyStr(t, pubNews.do(t, "SET", "k1:1", "v"), "OK")
	requireReplyErr(t, pubNews.do(t, "SET", "k2:1", "v"), "NOPERM No permissions to access a key")
	requireReplyErr(t, pubNews.do(t, "PUBLISH", "sports:1", "x"), "NOPERM No permissions to access a channel")

	// 订阅：reader 订阅 news:1，pubnews 发布可投递；pubsports 的频道不被投递。
	reader.write("SUBSCRIBE", "news:1")
	subAck, err := reader.read()
	if err != nil || len(subAck.elems) != 3 || subAck.elems[0].text != "subscribe" {
		t.Fatalf("reader SUBSCRIBE ack: %+v %v", subAck, err)
	}
	pubSports.write("SUBSCRIBE", "sports:1")
	sportsAck, err := pubSports.read()
	if err != nil || len(sportsAck.elems) != 3 {
		t.Fatalf("pubsports SUBSCRIBE ack: %+v %v", sportsAck, err)
	}

	if r := pubNews.do(t, "PUBLISH", "news:1", "hello"); r.kind != ':' || r.num != 1 {
		t.Fatalf("PUBLISH news:1 receivers = %+v, want 1", r)
	}
	msg, err := reader.read()
	if err != nil || len(msg.elems) != 3 || msg.elems[0].text != "message" ||
		msg.elems[1].text != "news:1" || msg.elems[2].text != "hello" {
		t.Fatalf("reader message = %+v %v", msg, err)
	}

	// PUBSUB 自省按当前用户过滤：pubnews 看不到 sports:1，NUMSUB 对越权频道返回 0。
	chans := pubNews.do(t, "PUBSUB", "CHANNELS")
	for _, e := range chans.elems {
		if e.text == "sports:1" {
			t.Fatalf("PUBSUB CHANNELS leaked sports:1 to pubnews: %+v", chans)
		}
	}
	nums := pubNews.do(t, "PUBSUB", "NUMSUB", "sports:1", "news:1")
	if len(nums.elems) != 4 || nums.elems[0].text != "sports:1" || nums.elems[1].num != 0 ||
		nums.elems[2].text != "news:1" || nums.elems[3].num != 1 {
		t.Fatalf("PUBSUB NUMSUB = %+v", nums)
	}

	// PSUBSCRIBE 按允许 pattern 字面匹配。
	requireReplyErr(t, pubNews.do(t, "PSUBSCRIBE", "*"), "NOPERM No permissions to access a channel")
	reader.write("PSUBSCRIBE", "news:*")
	if ack, err := reader.read(); err != nil || len(ack.elems) != 3 {
		t.Fatalf("reader PSUBSCRIBE ack: %+v %v", ack, err)
	}
}

// TestACLMatrixTransactionACL：事务期 ACL 拒绝语义（队列期 NOPERM → EXECABORT、
// 规则变化 → 逐命令 NOPERM、语法先于 ACL）。
func TestACLMatrixTransactionACL(t *testing.T) {
	t.Parallel()
	addr := startACLMatrixServer(t, []string{
		"user default off",
		"user tx on >pw +get +multi +exec +watch ~a:*",
		"user admin on >adminpw +@all ~* &*",
	})
	admin := dialRawACL(t, addr)
	requireReplyStr(t, admin.do(t, "AUTH", "admin", "adminpw"), "OK")
	c := dialRawACL(t, addr)
	requireReplyStr(t, c.do(t, "AUTH", "tx", "pw"), "OK")
	// 种子键保证 GET 不会因键缺失走错误路径。
	requireReplyStr(t, admin.do(t, "SET", "a:1", "seed"), "OK")
	// 诊断：确认 tx 用户的 key 规则与直接 GET 行为。
	if r := c.do(t, "GET", "a:1"); r.kind == '-' {
		t.Fatalf("direct GET a:1 failed before transaction: %s", r.text)
	}

	// 语法（arity）错误先于 ACL。
	requireReplyErr(t, c.do(t, "DEL"), "ERR wrong number of arguments for 'del' command")

	// 队列期 NOPERM → EXECABORT，后续命令仍可入队但整体丢弃。
	requireReplyStr(t, c.do(t, "MULTI"), "OK")
	requireReplyErr(t, c.do(t, "SET", "a:1", "v"), "no permissions to run the 'set' command")
	requireReplyStr(t, c.do(t, "GET", "a:1"), "QUEUED")
	requireReplyErr(t, c.do(t, "EXEC"), "EXECABORT Transaction discarded because of previous errors.")

	// MULTI 中 WATCH 越权 key（NOPERM）同样置 dirty。
	requireReplyStr(t, c.do(t, "MULTI"), "OK")
	requireReplyErr(t, c.do(t, "WATCH", "other"), "NOPERM No permissions to access a key")
	requireReplyStr(t, c.do(t, "GET", "a:1"), "QUEUED")
	requireReplyErr(t, c.do(t, "EXEC"), "EXECABORT Transaction discarded because of previous errors.")

	// 规则在排队后变化：EXEC 逐命令返回 rules changed NOPERM。
	requireReplyStr(t, c.do(t, "MULTI"), "OK")
	requireReplyStr(t, c.do(t, "GET", "a:1"), "QUEUED")
	requireReplyStr(t, admin.do(t, "ACL", "SETUSER", "tx", "-get"), "OK")
	exec := c.do(t, "EXEC")
	if len(exec.elems) != 1 {
		t.Fatalf("EXEC result: %+v", exec)
	}
	requireReplyErr(t, exec.elems[0], "ACLs rules changed between the moment the transaction was accumulated")
}

// TestACLMatrixReplicationMultiUser：多副本使用同一受限复制用户、受限应用用户写入传播、
// 缺少 +psync 的同名复制用户无法建立复制。
func TestACLMatrixReplicationMultiUser(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	masterPath := t.TempDir()
	masterDB, err := store.NewBotreonStore(masterPath)
	if err != nil {
		t.Fatalf("master store: %v", err)
	}
	masterRepl := replication.NewReplicationManager(masterDB)
	masterHandler := &server.Handler{
		Db:          masterDB,
		Ctx:         context.Background(),
		Replication: masterRepl,
		Backup:      backup.NewBackupManager(masterDB, masterPath+"/backup"),
		PubSub:      store.NewPubSubManager(),
		ACLInlineUsers: []string{
			"user default off",
			"user admin on >adminpw +@all ~* &*",
			"user replica on >replpw +ping +replconf +psync +sync",
			"user app on >apppw ~app:* +get +set",
			"user impostor on >ipw +ping +replconf",
		},
	}
	masterLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("master listen: %v", err)
	}
	go func() { _ = masterHandler.ServeTCP(masterLn) }()

	type replicaEnv struct {
		client *redis.Client
		repl   *replication.ReplicationManager
		db     *store.BotreonStore
		ln     net.Listener
	}
	var replicas []*replicaEnv
	newReplica := func(user, pass string) *replicaEnv {
		db, err := store.NewBotreonStore(t.TempDir())
		if err != nil {
			t.Fatalf("replica store: %v", err)
		}
		repl := replication.NewReplicationManager(db)
		repl.SetMasterAuth(user, pass)
		h := &server.Handler{
			Db:          db,
			Ctx:         context.Background(),
			Replication: repl,
			Backup:      backup.NewBackupManager(db, t.TempDir()),
			PubSub:      store.NewPubSubManager(),
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("replica listen: %v", err)
		}
		go func() { _ = h.ServeTCP(ln) }()
		cl := redis.NewClient(&redis.Options{Addr: ln.Addr().String()})
		replicas = append(replicas, &replicaEnv{client: cl, repl: repl, db: db, ln: ln})
		return replicas[len(replicas)-1]
	}
	r1 := newReplica("replica", "replpw")
	r2 := newReplica("replica", "replpw")
	impostor := newReplica("impostor", "ipw")

	t.Cleanup(func() {
		for _, r := range replicas {
			_ = r.client.Do(ctx, "REPLICAOF", "NO", "ONE").Err()
			replication.StopSlaveReplication(r.repl)
			_ = r.client.Close()
			_ = r.ln.Close()
			_ = r.db.Close()
		}
		_ = masterLn.Close()
		_ = masterDB.Close()
	})

	host, port, _ := strings.Cut(masterLn.Addr().String(), ":")
	for _, r := range replicas {
		if err := r.client.Do(ctx, "REPLICAOF", host, port).Err(); err != nil {
			t.Fatalf("REPLICAOF: %v", err)
		}
	}

	admin := redis.NewClient(&redis.Options{
		Addr:     masterLn.Addr().String(),
		Username: "admin",
		Password: "adminpw",
	})
	defer admin.Close()
	app := redis.NewClient(&redis.Options{
		Addr:     masterLn.Addr().String(),
		Username: "app",
		Password: "apppw",
	})
	defer app.Close()

	// 受限应用用户写入 → 两个合法副本均收到。
	if err := app.Set(ctx, "app:repl", "v1", 0).Err(); err != nil {
		t.Fatalf("app SET: %v", err)
	}
	for i, r := range []*replicaEnv{r1, r2} {
		ok := testutil.Poll(ctx, 8*time.Second, func() bool {
			got, err := r.client.Get(ctx, "app:repl").Result()
			return err == nil && got == "v1"
		})
		if !ok {
			t.Fatalf("replica %d did not receive app write", i+1)
		}
	}

	// 缺 +psync 的 impostor 副本不得建立复制；合法副本数为 2。
	if testutil.Poll(ctx, time.Second, func() bool {
		return impostorPropagated(ctx, admin, impostor.client)
	}) {
		t.Fatal("impostor replica unexpectedly received master data")
	}
	if n := masterRepl.GetSlaveCount(); n != 2 {
		t.Fatalf("master connected_slaves = %d, want 2 (only legitimate replicas)", n)
	}
}

// impostorPropagated 通过 master 写入并检查 impostor 是否收到（不应收到）。
func impostorPropagated(ctx context.Context, admin *redis.Client, impostor *redis.Client) bool {
	if err := admin.Set(ctx, "aclmatrix:impostor", "v", 0).Err(); err != nil {
		return false
	}
	got, err := impostor.Get(ctx, "aclmatrix:impostor").Result()
	return err == nil && got == "v"
}
