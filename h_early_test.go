package mux

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/bufio"
	M "github.com/sagernet/sing/common/metadata"
)

// hGate is a connection on which writes wait while it is shut, as on a busy line.
type hGate struct {
	net.Conn
	access sync.Mutex
	shut   chan struct{}
}

func (g *hGate) Write(p []byte) (int, error) {
	g.access.Lock()
	shut := g.shut
	g.access.Unlock()
	if shut != nil {
		<-shut
	}
	return g.Conn.Write(p)
}

func (g *hGate) close() {
	g.access.Lock()
	g.shut = make(chan struct{})
	g.access.Unlock()
}

func (g *hGate) open() {
	g.access.Lock()
	close(g.shut)
	g.shut = nil
	g.access.Unlock()
}

// The request and the response of a stream are sent once, also when the relay's deadline for them is over before
// their turn comes. They were sent twice, and the app or the destination got the second as data.
func TestH_EarlyHandshakeIsSentOnce(t *testing.T) {
	for protocol, name := range map[byte]string{ProtocolSmux: "smux", ProtocolRMux: "rmux", ProtocolYAMux: "yamux", ProtocolH2Mux: "h2mux"} {
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			near, err := net.Dial("tcp", listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			far, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			up, down := &hGate{Conn: near}, &hGate{Conn: far}
			client, err := newClientSession(up, protocol)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			server, err := newServerSession(down, protocol)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			stream, err := client.Open()
			if err != nil {
				t.Fatal(err)
			}
			app := &clientConn{Conn: stream, destination: M.ParseSocksaddr("192.0.2.1:80")}
			early := func(gate *hGate, conn net.Conn, data string) {
				gate.close()
				conn.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
				conn.Write(nil)
				conn.SetWriteDeadline(time.Time{})
				time.Sleep(100 * time.Millisecond)
				written := make(chan error, 1)
				go func() {
					_, err := conn.Write([]byte(data))
					written <- err
				}()
				time.Sleep(50 * time.Millisecond)
				gate.open()
				if err := <-written; err != nil {
					t.Fatal(err)
				}
			}
			read := func(conn net.Conn, want string) {
				conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				got := make([]byte, len(want))
				if _, err := io.ReadFull(conn, got); err != nil || string(got) != want {
					t.Fatalf("got %q, not %q: %v", got, want, err)
				}
			}
			early(up, app, "question")
			accepted, err := server.Accept()
			if err != nil {
				t.Fatal(err)
			}
			if _, err = ReadStreamRequest(accepted); err != nil {
				t.Fatal(err)
			}
			read(accepted, "question")
			early(down, &serverConn{ExtendedConn: bufio.NewExtendedConn(accepted)}, "answer")
			read(app, "answer")
		})
	}
}
