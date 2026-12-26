package rmux

import (
	"io"
	"net"
	"testing"
	"time"
)

// An app that closes a download ends it on the other side too. The server went on sending until the source had
// no more, and the client threw it away.
func TestH_CloseEndsThePeersWrites(t *testing.T) {
	for _, version := range []int{1, 2} {
		for _, halfClose := range []bool{false, true} {
			client, server := hPair(t, version)
			app, err := client.OpenStream()
			if err != nil {
				t.Fatal(err)
			}
			app.Write([]byte("last words"))
			peer, err := server.AcceptStream()
			if err != nil {
				t.Fatal(err)
			}
			ended := make(chan error, 1)
			go func() {
				for {
					if _, err := peer.Write(make([]byte, 1000)); err != nil {
						ended <- err
						return
					}
				}
			}()
			if _, err = io.ReadFull(app, make([]byte, 5000)); err != nil {
				t.Fatal(err)
			}
			if halfClose {
				app.CloseWrite()
				if _, err = io.ReadFull(app, make([]byte, 5000)); err != nil {
					t.Fatal("a half-closed stream still receives: ", err)
				}
			}
			app.Close()
			select {
			case <-ended:
			case <-time.After(2 * time.Second):
				t.Fatalf("version %d, half-closed %v: the peer still sends", version, halfClose)
			}
			if said, err := io.ReadAll(peer); err != nil || string(said) != "last words" {
				t.Fatalf("the peer read %q, %v", said, err)
			}
			peer.Close()
		}
	}
}

func hPair(t *testing.T, version int) (client, server *Session) {
	config := DefaultConfig()
	config.Version = version
	config.KeepAliveDisabled = true
	a, b := net.Pipe()
	client, err := Client(a, config)
	if err != nil {
		t.Fatal(err)
	}
	server, err = Server(b, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	return
}
