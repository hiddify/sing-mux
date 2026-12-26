package mux

import (
	"net"
	"time"
)

// hEarly is the request or the response that a stream begins with, when it is sent before there is any data.
//
// The relay does that with an empty Write and a deadline of 300 ms. smux and rmux say "timeout" when a frame waits
// longer for its turn, on a busy line, but they leave it in the queue and send it later. So the next Write sent the
// request or the response once more, and the app got bytes that nobody had written.
type hEarly struct {
	done chan struct{}
	err  error
}

// send sends it in the background, without a deadline: a frame that has begun can not be taken back.
func (e *hEarly) send(conn net.Conn, content []byte) {
	_ = conn.SetWriteDeadline(time.Time{}) // h2mux has none, and says so with an error
	e.done = make(chan struct{})
	go func() {
		_, e.err = conn.Write(content)
		close(e.done)
	}()
}

// wait is called before each Write: the data comes after it.
func (e *hEarly) wait() error {
	if e.done == nil {
		return nil
	}
	<-e.done
	return e.err
}

// sent tells whether nothing has to wait for it any more.
func (e *hEarly) sent() bool {
	if e.done == nil {
		return true
	}
	select {
	case <-e.done:
		return e.err == nil
	default:
		return false
	}
}
