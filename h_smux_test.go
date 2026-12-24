package mux

import (
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/sagernet/sing/common/bufio"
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

// Several paused apps cost the others one wait, not one after another: those left fill the session again at once.
func TestH_SmuxManyPausedAppsAreOneWait(t *testing.T) {
	client, server := hSmuxPair(t)
	watched := client.(*smuxSession).watched
	watched.access.Lock()
	watched.timeout = time.Second
	watched.access.Unlock()
	for range 8 {
		defer hSmuxDownload(t, client, server).Close()
	}
	reading := hSmuxDownload(t, client, server)
	defer reading.Close()
	reading.SetReadDeadline(time.Now().Add(20 * time.Second))
	started := time.Now()
	if _, err := io.CopyN(io.Discard, reading, 32<<20); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(started); took > 3*time.Second {
		t.Fatal("the others waited again for each paused app: ", took)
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

// hSmuxQuiet is a stream whose app waits for data for longer than a session may stand still. The other side
// has the data only when answer is written to.
func hSmuxQuiet(t *testing.T, from, to abstractSession) (stream, answer net.Conn) {
	t.Helper()
	stream, err := from.Open()
	if err != nil {
		t.Fatal(err)
	}
	answer, err = to.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stream.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadFull(answer, make([]byte, 5)); err != nil {
		t.Fatal(err)
	}
	go io.ReadFull(stream, make([]byte, 5)) // both wait
	go io.ReadFull(answer, make([]byte, 5))
	time.Sleep(2 * hStallTimeout)
	return
}

// A connection with nothing to say is held up by nobody: a paused download beside it stays.
func TestH_SmuxPauseBesideAQuietStream(t *testing.T) {
	client, server := hSmuxPair(t)
	hSmuxQuiet(t, client, server)
	paused := hSmuxDownload(t, client, server)
	defer paused.Close()
	time.Sleep(5 * hStallTimeout)
	paused.SetReadDeadline(time.Now().Add(20 * time.Second))
	if n, err := io.CopyN(io.Discard, paused, 16<<20); err != nil {
		t.Fatal(n, err)
	}
}

// The same on a server, where an upload waits for its destination.
func TestH_SmuxServerPauseBesideAQuietStream(t *testing.T) {
	client, server := hSmuxPair(t)
	hSmuxQuiet(t, client, server)
	paused := hSmuxDownload(t, server, client)
	defer paused.Close()
	if _, err := io.CopyN(io.Discard, paused, 1<<20); err != nil {
		t.Fatal(err)
	}
	time.Sleep(4 * hStallTimeout)
	paused.SetReadDeadline(time.Now().Add(20 * time.Second))
	if n, err := io.CopyN(io.Discard, paused, 15<<20); err != nil {
		t.Fatal(n, err)
	}
}

// Only what fills the session is ended, and its reader learns that data is missing.
func TestH_SmuxEndsOnlyWhatFillsTheSession(t *testing.T) {
	client, server := hSmuxPair(t)
	empty, err := client.Open()
	if err != nil {
		t.Fatal(err)
	}
	answer, err := server.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer answer.Close()
	if _, err = answer.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadFull(empty, make([]byte, 5)); err != nil { // and reads no more: it has nothing either
		t.Fatal(err)
	}
	paused := hSmuxDownload(t, client, server)
	defer paused.Close()
	reading := hSmuxDownload(t, client, server)
	reading.SetReadDeadline(time.Now().Add(20 * time.Second))
	if _, err = io.CopyN(io.Discard, reading, 16<<20); err != nil {
		t.Fatal(err)
	}
	if _, err = empty.Write([]byte("x")); err != nil {
		t.Fatal("a stream that holds nothing was ended: ", err)
	}
	if _, err = io.Copy(io.Discard, paused); err != errHStalled {
		t.Fatal("the lost data looks like the end: ", err)
	}
}

// An app that dropped its stream without Close leaves nothing in the session.
func TestH_SmuxDroppedStreamEnds(t *testing.T) {
	client, server := hSmuxPair(t)
	func() {
		if _, err := client.Open(); err != nil {
			t.Fatal(err)
		}
		if _, err := server.Accept(); err != nil {
			t.Fatal(err)
		}
	}()
	watched := server.(*smuxSession).watched
	for range 100 {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
		watched.access.Lock()
		n := len(watched.streams)
		watched.access.Unlock()
		if n == 0 && server.NumStreams() == 0 {
			return
		}
	}
	t.Fatal("the stream is kept")
}

func TestH_SmuxWritesSeveralFramesAtOnce(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, ok := bufio.CreateVectorisedWriter(newHSmux(conn)); !ok {
		t.Fatal("every frame is copied")
	}
}
