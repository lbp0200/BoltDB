package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

type migrateOptions struct {
	host          string
	port          string
	destinationDB int
	timeout       time.Duration
	copyKey       bool
	replace       bool
	authUser      string
	authPassword  string
	hasAuth       bool
	auth2         bool
	keys          []string
}

// handleMIGRATE 实现 MIGRATE 命令。
// 源端在 key 锁内完成快照、目标 RESTORE 与删除；MIGRATE 自身不传播，
// 实际 DEL 已写入 REPLLOG，这里仅负责即时排水。
func (h *Handler) handleMIGRATE(state *connState, args [][]byte, _ string) proto.RESP {
	opts, errResp := parseMigrateOptions(args)
	if errResp != nil {
		return errResp
	}

	var conn net.Conn
	var reader *bufio.Reader
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
	}()
	restore := func(item store.MigrateItem) error {
		if conn == nil {
			var err error
			conn, reader, err = openMigrateTarget(state.ctx, opts)
			if err != nil {
				return err
			}
		}
		command := [][]byte{
			[]byte("RESTORE"),
			[]byte(item.Key),
			[]byte(strconv.FormatInt(item.TTLMillis, 10)),
			item.Payload,
		}
		if opts.replace {
			command = append(command, []byte("REPLACE"))
		}
		return migrateRoundTrip(conn, reader, opts.timeout, command)
	}

	migrated, deleted, err := h.Db.MigrateKeys(opts.keys, opts.copyKey, restore)
	h.markDirtyKeys(state, deleted...)
	if len(deleted) > 0 && h.Replication != nil && h.Replication.IsMaster() {
		command := make([][]byte, 1, len(deleted)+1)
		command[0] = []byte("DEL")
		for _, key := range deleted {
			command = append(command, []byte(key))
		}
		h.Replication.PropagateCommand(command)
	}
	if err != nil {
		if strings.HasPrefix(err.Error(), "ERR ") || strings.HasPrefix(err.Error(), "IOERR ") {
			return proto.NewError(err.Error())
		}
		return proto.NewError("ERR MIGRATE: " + err.Error())
	}
	if len(migrated) == 0 {
		return proto.NewSimpleString("NOKEY")
	}
	return proto.OK
}

func parseMigrateOptions(args [][]byte) (migrateOptions, proto.RESP) {
	opts := migrateOptions{keys: []string{}}
	if len(args) < 5 {
		return opts, arityError("migrate")
	}
	opts.host = string(args[0])
	opts.port = string(args[1])
	port, err := strconv.Atoi(opts.port)
	if err != nil || port < 1 || port > 65535 {
		return opts, proto.NewError("ERR value is not an integer or out of range")
	}
	destinationDB, err := strconv.Atoi(string(args[3]))
	if err != nil {
		return opts, proto.NewError("ERR value is not an integer or out of range")
	}
	if destinationDB < 0 {
		return opts, proto.NewError("ERR DB index is out of range")
	}
	opts.destinationDB = destinationDB
	timeoutMS, err := strconv.ParseInt(string(args[4]), 10, 64)
	const maxTimeoutMS = int64((time.Duration(1<<63 - 1)) / time.Millisecond)
	if err != nil || timeoutMS < 0 || timeoutMS > maxTimeoutMS {
		return opts, proto.NewError("ERR timeout is not an integer or out of range")
	}
	opts.timeout = time.Duration(timeoutMS) * time.Millisecond

	keyArg := string(args[2])
	if keyArg != "" {
		opts.keys = append(opts.keys, keyArg)
	}
	for i := 5; i < len(args); i++ {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "COPY":
			opts.copyKey = true
		case "REPLACE":
			opts.replace = true
		case "AUTH", "AUTH2":
			if opts.hasAuth {
				return opts, proto.NewError("ERR syntax error")
			}
			argc := 1
			if opt == "AUTH2" {
				argc = 2
			}
			if i+argc >= len(args) {
				return opts, proto.NewError("ERR syntax error")
			}
			if opt == "AUTH2" {
				opts.auth2 = true
				opts.authUser = string(args[i+1])
				opts.authPassword = string(args[i+2])
			} else {
				opts.authUser = "default"
				opts.authPassword = string(args[i+1])
			}
			opts.hasAuth = true
			i += argc
		case "KEYS":
			if keyArg != "" || i+1 >= len(args) {
				return opts, proto.NewError("ERR syntax error")
			}
			for _, key := range args[i+1:] {
				opts.keys = append(opts.keys, string(key))
			}
			i = len(args)
		default:
			return opts, proto.NewError("ERR syntax error")
		}
	}
	if len(opts.keys) == 0 {
		return opts, proto.NewError("ERR no keys to migrate")
	}
	return opts, nil
}

func openMigrateTarget(ctx context.Context, opts migrateOptions) (net.Conn, *bufio.Reader, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	address := net.JoinHostPort(opts.host, opts.port)
	dialer := net.Dialer{Timeout: opts.timeout}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, nil, fmt.Errorf("IOERR error or timeout connecting to %s: %w", address, err)
	}
	reader := bufio.NewReader(conn)
	if opts.hasAuth {
		command := [][]byte{[]byte("AUTH"), []byte(opts.authPassword)}
		if opts.auth2 {
			command = [][]byte{[]byte("AUTH"), []byte(opts.authUser), []byte(opts.authPassword)}
		}
		if err := migrateRoundTrip(conn, reader, opts.timeout, command); err != nil {
			_ = conn.Close()
			return nil, nil, err
		}
	}
	selectCommand := [][]byte{[]byte("SELECT"), []byte(strconv.Itoa(opts.destinationDB))}
	if err := migrateRoundTrip(conn, reader, opts.timeout, selectCommand); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, reader, nil
}

func migrateRoundTrip(conn net.Conn, reader *bufio.Reader, timeout time.Duration, command [][]byte) error {
	if err := migrateSetDeadline(conn, timeout); err != nil {
		return fmt.Errorf("IOERR error setting target deadline: %w", err)
	}
	if err := writeMigrateCommand(conn, command); err != nil {
		return fmt.Errorf("IOERR error or timeout writing to target: %w", err)
	}
	if err := migrateSetDeadline(conn, timeout); err != nil {
		return fmt.Errorf("IOERR error setting target deadline: %w", err)
	}
	resp, err := proto.ReadRESP(reader)
	if err != nil {
		return fmt.Errorf("IOERR error or timeout reading from target: %w", err)
	}
	if targetErr := targetRespError(resp); targetErr != "" {
		return fmt.Errorf("ERR Target instance replied with error: %s", targetErr)
	}
	return nil
}

func migrateSetDeadline(conn net.Conn, timeout time.Duration) error {
	if timeout <= 0 {
		return conn.SetDeadline(time.Time{})
	}
	return conn.SetDeadline(time.Now().Add(timeout))
}

func writeMigrateCommand(conn net.Conn, command [][]byte) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "*%d\r\n", len(command))
	for _, arg := range command {
		fmt.Fprintf(&buf, "$%d\r\n", len(arg))
		buf.Write(arg)
		buf.WriteString("\r\n")
	}
	data := buf.Bytes()
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}
