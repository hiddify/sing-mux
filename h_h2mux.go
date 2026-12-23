package mux

import "net"

// HWrapH2Client wraps the connection of every h2mux client session. sing-box sets it, before any
// client is made, to hold the memory of streams that are read slowly (hiddify/h2window).
var HWrapH2Client = func(conn net.Conn) net.Conn { return conn }
