package mux

import (
	"net"
	"sync"
	"time"

	"github.com/sagernet/smux"
)

// hStallTimeout is how long an app may read nothing while its session stands still because of it. A
// variable for the tests.
var hStallTimeout = 5 * time.Second

// hSmuxBuffer is how much of a session may wait for its readers. Under a memory limit it is a quarter: a
// router with four sessions held 16 MB, half of what it may have. It does not limit the speed, as the server
// does not wait for the readers.
func hSmuxBuffer(ordinary int) int {
	if hLowMemory() || hMemoryLimited() {
		return ordinary / 4
	}
	return ordinary
}

// hSmux keeps one app that stopped reading (a paused video) from stopping the others of its session.
//
// smux's first protocol has no window per stream: the session reads on until hSmuxBuffer in all waits for their
// readers, and then nothing more, for nobody. So when it could not go on for hStallTimeout while others wait
// for data, the streams nobody reads are ended.
type hSmux struct {
	net.Conn // the session's

	timeout time.Duration // hStallTimeout

	access  sync.Mutex
	reading bool      // the session waits for the network, not for an app
	since   time.Time // when it last stopped to
	timer   *time.Timer
	armed   bool
	streams map[*hSmuxStream]struct{}
}

func newHSmux(conn net.Conn) *hSmux {
	return &hSmux{Conn: conn, timeout: hStallTimeout, reading: true, streams: make(map[*hSmuxStream]struct{})}
}

// Read is called by the session's receive loop alone, whenever it has room for more.
func (c *hSmux) Read(p []byte) (int, error) {
	c.access.Lock()
	c.reading = true
	c.access.Unlock()
	n, err := c.Conn.Read(p)
	c.access.Lock()
	defer c.access.Unlock()
	if err != nil {
		return n, err // the session ends
	}
	c.reading, c.since = false, time.Now()
	if !c.armed {
		c.armed = true
		if c.timer == nil {
			c.timer = time.AfterFunc(c.timeout, c.check)
		} else {
			c.timer.Reset(c.timeout)
		}
	}
	return n, err
}

// check runs once hStallTimeout after data came, not while the session is quiet.
func (c *hSmux) check() {
	c.access.Lock()
	if c.reading {
		c.armed = false
		c.access.Unlock()
		return
	}
	now := time.Now()
	if left := c.timeout - now.Sub(c.since); left > 0 {
		c.timer.Reset(left)
		c.access.Unlock()
		return
	}
	var stalled []*hSmuxStream
	waiting := false
	for s := range c.streams {
		if s.reading {
			waiting = true
		} else if now.Sub(s.since) >= c.timeout {
			stalled = append(stalled, s)
		}
	}
	if !waiting {
		stalled = nil // it holds up nobody
	}
	// once no stream is left there is nothing to wait for, and the next Read arms it again
	if c.armed = len(c.streams) > len(stalled); c.armed {
		c.timer.Reset(c.timeout)
	}
	c.access.Unlock()
	for _, s := range stalled {
		s.Close()
	}
}

// stream follows who reads.
func (c *hSmux) stream(stream *smux.Stream) net.Conn {
	s := &hSmuxStream{Conn: stream, session: c, since: time.Now()}
	c.access.Lock()
	c.streams[s] = struct{}{}
	c.access.Unlock()
	return s
}

type hSmuxStream struct {
	net.Conn
	session *hSmux
	reading bool      // it waits for data; under the session's access, as since
	since   time.Time // when it last got some
}

func (s *hSmuxStream) Read(p []byte) (int, error) {
	s.mark(true)
	defer s.mark(false)
	return s.Conn.Read(p)
}

func (s *hSmuxStream) mark(reading bool) {
	s.session.access.Lock()
	s.reading, s.since = reading, time.Now()
	s.session.access.Unlock()
}

func (s *hSmuxStream) Close() error {
	s.session.access.Lock()
	delete(s.session.streams, s)
	s.session.access.Unlock()
	return s.Conn.Close()
}
