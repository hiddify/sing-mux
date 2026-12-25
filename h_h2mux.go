package mux

import "net"

// HWrapH2Client wraps the connection of every h2mux client session. sing-box sets it, before any
// client is made, to hold the memory of streams that are read slowly (hiddify/h2window).
var HWrapH2Client = func(conn net.Conn) net.Conn { return conn }

// hH2UploadWindow is what a client may send on a stream before it is read; 0 is the server's own 1 MB, which
// is at most 140 Mbit/s at 60 ms.
func hH2UploadWindow() int32 {
	if hLowMemory() || hMemoryLimited() {
		return 0
	}
	return 4 << 20
}
