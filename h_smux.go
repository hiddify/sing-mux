package mux

import (
	"encoding/binary"
	"net"
	"runtime"
	"slices"
	"sync"
	"time"
	"weak"

	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	N "github.com/sagernet/sing/common/network"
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
// readers, and then nothing more, for nobody. So when it could not go on for hStallTimeout and that holds
// another stream up, the streams that fill it are ended. The paused ones that are left fill it again at once,
// so for a while after that a tenth of hStallTimeout is enough: a video at a time, the others waited as long
// for each.
type hSmux struct {
	net.Conn // the session's

	timeout time.Duration // hStallTimeout
	silence *HSilence     // of a client, see h_silence.go

	// of Read, which the session's receive loop alone calls
	header   [hSmuxHeader]byte
	have     int // how much of header is read
	incoming int // how much of the frame's data is to come

	access  sync.Mutex
	reading bool      // the session waits for the network, not for an app
	since   time.Time // when it last stopped to
	ended   time.Time // when check last ended streams
	timer   *time.Timer
	armed   bool
	streams map[uint32]*hSmuxState
}

// hSmuxHeader is version, command, length (2) and stream (4) of a frame.
const (
	hSmuxHeader = 8
	hSmuxSYN    = 0
	hSmuxPSH    = 2
)

func newHSmux(conn net.Conn) *hSmux {
	return &hSmux{Conn: conn, timeout: hStallTimeout, reading: true, streams: make(map[uint32]*hSmuxState)}
}

// CreateVectorisedWriter lets the session write several frames at once, where conn can.
func (c *hSmux) CreateVectorisedWriter() (N.VectorisedWriter, bool) {
	return bufio.CreateVectorisedWriter(c.Conn)
}

// Read is called whenever the session has room for more.
func (c *hSmux) Read(p []byte) (int, error) {
	c.access.Lock()
	c.reading = true
	c.access.Unlock()
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.silence.Heard()
	}
	c.access.Lock()
	defer c.access.Unlock()
	c.scan(p[:n])
	if err != nil {
		return n, err // the session ends
	}
	c.reading, c.since = false, time.Now()
	if !c.armed {
		c.armed = true
		if c.timer == nil {
			c.timer = time.AfterFunc(c.wait(c.since), c.check)
		} else {
			c.timer.Reset(c.wait(c.since))
		}
	}
	return n, err
}

// wait is how long the session may stand still before something is done.
func (c *hSmux) wait(now time.Time) time.Duration {
	if now.Sub(c.ended) < 2*c.timeout {
		return c.timeout / 10
	}
	return c.timeout
}

// scan counts what comes for each stream.
func (c *hSmux) scan(p []byte) {
	for len(p) > 0 {
		if c.incoming > 0 {
			n := min(c.incoming, len(p))
			c.incoming -= n
			p = p[n:]
			continue
		}
		n := copy(c.header[c.have:], p)
		c.have += n
		p = p[n:]
		if c.have < len(c.header) {
			return
		}
		c.have = 0
		c.incoming = int(binary.LittleEndian.Uint16(c.header[2:]))
		id := binary.LittleEndian.Uint32(c.header[4:])
		switch s := c.streams[id]; {
		case c.header[1] == hSmuxSYN && s == nil:
			c.streams[id] = newHSmuxState()
		case c.header[1] == hSmuxPSH && s != nil: // else it was closed, and the session drops the data
			s.waits += c.incoming
			s.active, s.asked = time.Now(), false
		}
	}
}

// check runs once wait after data came, not while the session is quiet.
func (c *hSmux) check() {
	c.access.Lock()
	if c.reading {
		c.armed = false
		c.access.Unlock()
		return
	}
	now := time.Now()
	wait := c.wait(now)
	if left := wait - now.Sub(c.since); left > 0 {
		c.timer.Reset(left)
		c.access.Unlock()
		return
	}
	var stalled []*hSmuxState
	held, all := false, 0
	for _, s := range c.streams {
		all += s.waits
		if s.isHeld(c, now, wait) {
			held = true
		} else if !s.reading && s.waits > 0 && now.Sub(s.since) >= c.timeout {
			stalled = append(stalled, s)
		}
	}
	var streams []*smux.Stream
	if held {
		// half of what waits is enough for the session to go on
		slices.SortFunc(stalled, func(a, b *hSmuxState) int { return b.waits - a.waits })
		for free := 0; free < all/2 && len(stalled) > 0; stalled = stalled[1:] {
			s := stalled[0]
			free += s.waits
			if stream := s.stream.Value(); stream != nil {
				s.ended = true
				streams = append(streams, stream)
				c.ended = now
			}
		}
	}
	// once no stream is left there is nothing to wait for, and the next Read arms it again
	if c.armed = len(c.streams) > len(streams); c.armed {
		c.timer.Reset(c.wait(now) / 2)
	}
	c.access.Unlock()
	for _, stream := range streams {
		c.forget(stream.ID())
		stream.Close()
	}
}

func (c *hSmux) forget(id uint32) {
	c.access.Lock()
	state := c.streams[id]
	delete(c.streams, id)
	c.access.Unlock()
	if state != nil {
		state.watched.Close()
	}
}

// hSmuxState is what the session knows of a stream. All of it is under the session's access.
type hSmuxState struct {
	stream  weak.Pointer[smux.Stream] // a stream that is dropped without Close ends by itself
	waits   int                       // what came and was not read
	reading bool                      // the app waits for data
	since   time.Time                 // when it last got some
	active  time.Time                 // when data last came, or the app first wrote some after that
	asked   bool                      // it wrote some since
	ended   bool                      // by check
	watched *HSilenceStream
}

func newHSmuxState() *hSmuxState {
	now := time.Now()
	return &hSmuxState{since: now, active: now}
}

// isHeld says whether the stream most likely has no data because its session stands still. What the other side
// has for it nobody knows, and many wait for hours with nothing to come (an idle keep-alive, a push
// connection). So it must have been active shortly before the session stopped, or later.
func (s *hSmuxState) isHeld(c *hSmux, now time.Time, wait time.Duration) bool {
	if !s.reading || s.waits > 0 || s.active.Before(c.since.Add(-c.timeout)) {
		return false
	}
	return now.Sub(s.active) >= wait
}

// stream follows who reads.
func (c *hSmux) stream(stream *smux.Stream) net.Conn {
	c.access.Lock()
	defer c.access.Unlock()
	state := c.streams[stream.ID()]
	if state == nil {
		state = newHSmuxState()
		c.streams[stream.ID()] = state
	}
	state.stream = weak.Make(stream)
	if state.watched == nil {
		state.watched = c.silence.Open()
	}
	s := &hSmuxStream{Conn: stream, stream: stream, session: c, state: state}
	runtime.AddCleanup(s, c.forget, stream.ID())
	return s
}

type hSmuxStream struct {
	net.Conn // stream
	stream   *smux.Stream
	session  *hSmux
	state    *hSmuxState
}

// errHStalled is not the end of the stream: data was lost.
var errHStalled = E.New("the stream was not read, and its session needed the memory for others")

func (s *hSmuxStream) Read(p []byte) (int, error) {
	s.session.access.Lock()
	s.state.reading = true
	s.session.access.Unlock()
	n, err := s.stream.Read(p)
	s.session.access.Lock()
	defer s.session.access.Unlock()
	s.state.reading, s.state.since = false, time.Now()
	s.state.waits = max(0, s.state.waits-n)
	if err != nil && s.state.ended {
		err = errHStalled
	}
	return n, err
}

func (s *hSmuxStream) Write(p []byte) (int, error) {
	s.session.access.Lock()
	if !s.state.asked {
		s.state.asked, s.state.active = true, time.Now()
	}
	s.session.access.Unlock()
	s.state.watched.Asked()
	return s.stream.Write(p)
}

func (s *hSmuxStream) Close() error {
	s.session.forget(s.stream.ID())
	return s.stream.Close()
}
