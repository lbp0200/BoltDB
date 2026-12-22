package replication

import (
	"bufio"
	"net"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
)

func TestSendHandshakeWithMasterAuth(t *testing.T) {
	t.Parallel()
	serverEnd, clientEnd := net.Pipe()
	defer serverEnd.Close()
	defer clientEnd.Close()

	mc := &MasterConnection{
		Addr:   "127.0.0.1:6379",
		Conn:   clientEnd,
		Reader: bufio.NewReader(clientEnd),
		Writer: bufio.NewWriter(clientEnd),
		stopCh: make(chan struct{}),
	}
	rm := &ReplicationManager{}
	rm.SetMasterAuth("replica", "secret")
	sr := &SlaveReconnector{rm: rm}

	got := make(chan [][]byte, 1)
	go func() {
		br := bufio.NewReader(serverEnd)
		req, err := proto.ReadRESP(br)
		if err != nil {
			got <- nil
			return
		}
		got <- req.Args
		_, _ = serverEnd.Write([]byte("+OK\r\n"))
		for range 4 {
			_, err := proto.ReadRESP(br)
			if err != nil {
				return
			}
			_, _ = serverEnd.Write([]byte("+OK\r\n"))
		}
	}()

	if err := sr.sendHandshake(mc); err != nil {
		t.Fatalf("sendHandshake with auth: %v", err)
	}
	args := <-got
	if len(args) != 3 || string(args[0]) != "AUTH" ||
		string(args[1]) != "replica" || string(args[2]) != "secret" {
		t.Fatalf("first handshake command = %q", args)
	}
}

func TestSendHandshakeWithMasterAuthRejected(t *testing.T) {
	t.Parallel()
	serverEnd, clientEnd := net.Pipe()
	defer serverEnd.Close()
	defer clientEnd.Close()

	mc := &MasterConnection{
		Addr:   "127.0.0.1:6379",
		Conn:   clientEnd,
		Reader: bufio.NewReader(clientEnd),
		Writer: bufio.NewWriter(clientEnd),
		stopCh: make(chan struct{}),
	}
	rm := &ReplicationManager{}
	rm.SetMasterAuth("replica", "bad-secret")
	sr := &SlaveReconnector{rm: rm}

	go func() {
		br := bufio.NewReader(serverEnd)
		if _, err := proto.ReadRESP(br); err != nil {
			return
		}
		_, _ = serverEnd.Write([]byte("-WRONGPASS invalid username-password pair or user is disabled.\r\n"))
	}()
	if err := sr.sendHandshake(mc); err == nil {
		t.Fatal("sendHandshake with rejected AUTH succeeded")
	}
}
