package mux

import (
	"io"
	"net"
	"testing"
	"time"
)

func hSmuxPair(t *testing.T) (client, server abstractSession) {
	defer func(timeout time.Duration) { t.Cleanup(func() { hStallTimeout = timeout }) }(hStallTimeout)
	hStallTimeout = 300 * time.Millisecond
	a, b := net.Pipe()
	client, err := newClientSession(a, ProtocolSmux)
	if err != nil {
		t.Fatal(err)
	}
	server, err = newServerSession(b, ProtocolSmux)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close(); server.Close(); time.Sleep(10 * time.Millisecond) })
	return
}

// send opens a stream on which the server sends without end.
func hSmuxDownload(t *testing.T, client, server abstractSession) net.Conn {
	stream, err := client.Open()
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := server.Accept()
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer accepted.Close()
		b := make([]byte, 32<<10)
		for {
			if _, err := accepted.Write(b); err != nil {
				return
			}
		}
	}()
	return stream
}

// One app that stops reading does not stop the others of its session for good, and an app that is only
// waiting for data is left alone.
func TestH_SmuxPausedAppDoesNotStopTheOthers(t *testing.T) {
	client, server := hSmuxPair(t)
	quiet, err := client.Open()
	if err != nil {
		t.Fatal(err)
	}
	answer, err := server.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer answer.Close()
	got := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(quiet, make([]byte, 5))
		got <- err
	}()
	paused := hSmuxDownload(t, client, server)
	defer paused.Close()
	reading := hSmuxDownload(t, client, server)
	reading.SetReadDeadline(time.Now().Add(20 * time.Second))
	// more than the 4 MB the session holds: it goes on only without the paused one
	if _, err := io.CopyN(io.Discard, reading, 64<<20); err != nil {
		t.Fatal("the paused app stopped the other one: ", err)
	}
	if _, err := answer.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := <-got; err != nil {
		t.Fatal("an app that waited for data was ended: ", err)
	}
}

// A pause that holds up nobody ends nothing, also when the session is full.
func TestH_SmuxPauseAloneIsFine(t *testing.T) {
	client, server := hSmuxPair(t)
	stream := hSmuxDownload(t, client, server)
	defer stream.Close()
	time.Sleep(5 * hStallTimeout)
	stream.SetReadDeadline(time.Now().Add(20 * time.Second))
	if _, err := io.CopyN(io.Discard, stream, 16<<20); err != nil {
		t.Fatal(err)
	}
}
