package mux

import (
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-mux/internal/rmux" //H
	"github.com/sagernet/sing/common/bufio"
	N "github.com/sagernet/sing/common/network"
)

// HSilenceTimeout is how long a stream may wait for anything to come over its connection, after it sent
// something, until the connection takes no new streams. A variable for the tests.
var HSilenceTimeout = 15 * time.Second

// HSilence finds out that a connection which carries many streams is dead: the line was gone for a while, or a
// NAT forgot it. TCP itself notices after a quarter of an hour, and until then each new stream was sent into it
// and hung.
//
// It cannot ask: nothing answers smux's keep-alive frame, and a gRPC server ends the connection of a client that
// pings more than once in five minutes. It sees that a stream sent something and that nothing came over the
// connection since, for none of its streams. That may also be a slow answer, or an upload that is not
// acknowledged, so the connection and its streams stay as they are. Only the new ones go elsewhere, until
// something comes again.
type HSilence struct {
	heard   atomic.Int64 // when something last came
	gaveUp  atomic.Int64 // when a stream that was closed without any answer had sent something
	access  sync.Mutex
	streams map[*HSilenceStream]struct{}
}

// HSilenceStream is one of its streams.
type HSilenceStream struct {
	silence *HSilence
	asked   atomic.Int64 // when it first sent something after heard
}

var hSilenceStart = time.Now()

// hSilenceNow never returns 0. It stands still while the device sleeps, as time.Since does.
func hSilenceNow() int64 { return int64(time.Since(hSilenceStart)) + 1 }

func NewHSilence() *HSilence {
	return &HSilence{streams: make(map[*HSilenceStream]struct{})}
}

// Heard is called when something came over the connection.
func (s *HSilence) Heard() {
	if s != nil {
		s.heard.Store(hSilenceNow())
	}
}

// Open is called for each new stream.
func (s *HSilence) Open() *HSilenceStream {
	if s == nil {
		return nil
	}
	stream := &HSilenceStream{silence: s}
	s.access.Lock()
	s.streams[stream] = struct{}{}
	s.access.Unlock()
	return stream
}

// Silent tells whether new streams should not use the connection.
func (s *HSilence) Silent() bool {
	if s == nil {
		return false
	}
	heard, before := s.heard.Load(), hSilenceNow()-int64(HSilenceTimeout)
	waits := func(asked int64) bool { return asked > heard && asked <= before }
	if waits(s.gaveUp.Load()) {
		return true
	}
	s.access.Lock()
	defer s.access.Unlock()
	for stream := range s.streams {
		if waits(stream.asked.Load()) {
			return true
		}
	}
	return false
}

// Idle tells whether it has no streams.
func (s *HSilence) Idle() bool {
	s.access.Lock()
	defer s.access.Unlock()
	return len(s.streams) == 0
}

// Asked is called when the stream sends something.
func (s *HSilenceStream) Asked() {
	if s != nil && s.asked.Load() <= s.silence.heard.Load() {
		s.asked.Store(hSilenceNow())
	}
}

// Close may be called more than once.
func (s *HSilenceStream) Close() {
	if s == nil {
		return
	}
	silence := s.silence
	silence.access.Lock()
	_, open := silence.streams[s]
	delete(silence.streams, s)
	silence.access.Unlock()
	// An app that gave up says as much as one that still waits. One that closes right after it sent something
	// (the end of TLS) wants no answer.
	asked := s.asked.Load()
	if open && asked > silence.heard.Load() && hSilenceNow()-asked >= int64(HSilenceTimeout)/5 && silence.gaveUp.Load() <= silence.heard.Load() {
		silence.gaveUp.Store(asked)
	}
}

// hSilent is a session that may tell it.
type hSilent interface{ silent() bool }

func (s *clientSession) silent() bool {
	session, tells := s.abstractSession.(hSilent)
	return tells && session.silent()
}

// hSilenceConn is a connection that is watched.
type hSilenceConn struct {
	net.Conn
	silence *HSilence
}

func (c *hSilenceConn) CreateVectorisedWriter() (N.VectorisedWriter, bool) {
	return bufio.CreateVectorisedWriter(c.Conn)
}

func (c *hSilenceConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.silence.Heard()
	}
	return n, err
}

type hRmuxStream struct {
	*rmux.Stream
	watched *HSilenceStream
}

func (s *hRmuxStream) Write(p []byte) (int, error) {
	s.watched.Asked()
	return s.Stream.Write(p)
}

func (s *hRmuxStream) Close() error {
	s.watched.Close()
	return s.Stream.Close()
}
