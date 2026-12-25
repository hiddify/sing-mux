package mux

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// hLine is a server's address whose connections can go silent, as when a NAT forgot them: what is sent is
// taken and lost.
type hLine struct {
	N.Dialer
	address string
	access  sync.Mutex
	conns   []*hLineConn
}

type hLineConn struct {
	net.Conn
	dead atomic.Bool
}

func (c *hLineConn) Write(p []byte) (int, error) {
	if c.dead.Load() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

func (l *hLine) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	conn, err := net.Dial("tcp", l.address)
	if err != nil {
		return nil, err
	}
	l.access.Lock()
	defer l.access.Unlock()
	line := &hLineConn{Conn: conn}
	l.conns = append(l.conns, line)
	return line, nil
}

func (l *hLine) dialed() int {
	l.access.Lock()
	defer l.access.Unlock()
	return len(l.conns)
}

func (l *hLine) kill() {
	l.access.Lock()
	defer l.access.Unlock()
	for _, conn := range l.conns {
		conn.dead.Store(true)
	}
}

type hEchoHandler struct{ ServiceHandlerEx }

func (hEchoHandler) NewConnectionEx(ctx context.Context, conn net.Conn, source M.Socksaddr, destination M.Socksaddr, onClose N.CloseHandlerFunc) {
	io.Copy(conn, conn)
	conn.Close()
}

func hEcho(client *Client, wait time.Duration) (net.Conn, error) {
	conn, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("1.2.3.4:80"))
	if err != nil {
		return nil, err
	}
	conn.SetReadDeadline(time.Now().Add(wait))
	if _, err = conn.Write([]byte("ping")); err == nil {
		_, err = io.ReadFull(conn, make([]byte, 4))
	}
	conn.SetReadDeadline(time.Time{})
	return conn, err
}

func hSilenceClient(t *testing.T, protocol string) (*Client, *hLine) {
	timeout := HSilenceTimeout
	HSilenceTimeout = 500 * time.Millisecond
	t.Cleanup(func() { HSilenceTimeout = timeout })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	service, err := NewService(ServiceOptions{
		NewStreamContext: func(ctx context.Context, _ net.Conn) context.Context { return ctx },
		Logger:           logger.NOP(),
		HandlerEx:        hEchoHandler{},
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go service.NewConnectionEx(context.Background(), conn, M.Socksaddr{}, M.Socksaddr{}, nil)
		}
	}()
	line := &hLine{address: listener.Addr().String()}
	client, err := NewClient(Options{Dialer: line, Logger: logger.NOP(), Protocol: protocol, MaxConnections: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Reset)
	return client, line
}

// New streams leave a session that went silent, whether the app that noticed still waits or gave up.
func TestH_NewStreamsLeaveASilentSession(t *testing.T) {
	for _, protocol := range []string{"smux", "rmux"} {
		for _, gaveUp := range []bool{false, true} {
			client, line := hSilenceClient(t, protocol)
			first, err := hEcho(client, 5*time.Second)
			if err != nil {
				t.Fatal(protocol, ": ", err)
			}
			first.Close()
			time.Sleep(50 * time.Millisecond) // the server's goodbye comes first
			line.kill()
			lost, err := hEcho(client, HSilenceTimeout/2)
			if err == nil {
				t.Fatal(protocol, ": the line is not dead")
			}
			if gaveUp {
				lost.Close()
			} else {
				defer lost.Close()
			}
			time.Sleep(HSilenceTimeout)
			if conn, err := hEcho(client, 5*time.Second); err != nil {
				t.Fatalf("%s, gave up %v: a new stream still uses the dead session: %v", protocol, gaveUp, err)
			} else {
				conn.Close()
			}
			if line.dialed() != 2 {
				t.Fatalf("%s: %d connections", protocol, line.dialed())
			}
		}
	}
}

// A session that is only quiet is kept: with nothing sent, with a stream that waits for a push, and after an
// app that ended with something no server answers.
func TestH_AQuietSessionIsKept(t *testing.T) {
	for _, protocol := range []string{"smux", "rmux"} {
		client, line := hSilenceClient(t, protocol)
		waits, err := hEcho(client, 5*time.Second)
		if err != nil {
			t.Fatal(protocol, ": ", err)
		}
		defer waits.Close()
		for range 2 {
			line.access.Lock()
			line.conns[0].dead.Store(true) // the server answers nothing to the goodbye
			line.access.Unlock()
			last, err := client.DialContext(context.Background(), N.NetworkTCP, M.ParseSocksaddr("1.2.3.4:80"))
			if err != nil {
				t.Fatal(err)
			}
			last.Write([]byte("bye"))
			last.Close()
			time.Sleep(20 * time.Millisecond)
			line.conns[0].dead.Store(false)
			time.Sleep(HSilenceTimeout + 100*time.Millisecond)
			if line.dialed() != 1 {
				t.Fatal(protocol, ": a quiet session was left")
			}
		}
		if client.offerIsNew() {
			t.Fatal(protocol, ": a quiet session was left")
		}
	}
}

// offerIsNew tells whether the next stream would get a session of its own.
func (c *Client) offerIsNew() bool {
	c.access.Lock()
	defer c.access.Unlock()
	for element := c.connections.Front(); element != nil; element = element.Next() {
		if !element.Value.silent() {
			return false
		}
	}
	return true
}
