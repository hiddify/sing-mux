package mux

import (
	"math"
	"net"
	"runtime/debug"

	"github.com/hashicorp/yamux"
	"github.com/sagernet/sing/common"
)

// hYamuxStreamWindow is how far a yamux stream's receive window may grow.
//
// yamux starts every stream with a window of 256 KB and, by default, never lets it grow: the
// sender stops each time 256 KB wait to be read, until a window update comes back. A download
// through one stream over loopback ran at 10.6 Gbit/s; with a window that may grow to 1 MB it
// runs at 12.4, at 7% less CPU. A window is what the receiver allows, so any yamux peer follows
// it. A stream whose reader stops can hold up to this much, so it stays at 1 MB: at 4 MB the
// same download ran at 13.4 Gbit/s, but its process took 23 MB more memory.
//
// Under a memory limit (an iOS network extension may use 50 MB) or in low-memory mode, the window
// stays at 256 KB: there a stream's memory counts more than its speed.
func hYamuxStreamWindow() uint32 {
	if hLowMemory() || hMemoryLimited() {
		return yamux.DefaultConfig().MaxStreamWindowSize
	}
	return 1 << 20
}

// hLowMemory reports low-memory mode: a constant upstream, set at run time in Hiddify's sing.
var hLowMemory = func() bool {
	return common.LowMemory
}

// hMemoryLimited reports a Go memory limit (libbox.SetMemoryLimit); a negative argument reads it
// without changing it.
var hMemoryLimited = func() bool {
	return debug.SetMemoryLimit(-1) < math.MaxInt64
}

// HWrapYamuxClient wraps the connection of every yamux client session, and returns whom to tell what is
// read of its streams and the window yamux is to count with. sing-box sets it, before any connection is
// made. It is asked once per session; without a consumed the session stays as it is.
var HWrapYamuxClient = func(conn net.Conn) (wrapped net.Conn, consumed func(id uint32, n int), window uint32) {
	return conn, nil, 0
}

func (s *clientSession) hConsumed() func(id uint32, n int) {
	if session, isYamux := s.abstractSession.(*yamuxSession); isYamux {
		return session.consumed
	}
	return nil
}
