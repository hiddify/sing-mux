package mux

import (
	"io"
	"net"
	"reflect"

	"github.com/sagernet/sing-mux/internal/rmux" //H
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/smux"

	"github.com/hashicorp/yamux"
)

type abstractSession interface {
	Open() (net.Conn, error)
	Accept() (net.Conn, error)
	NumStreams() int
	Close() error
	IsClosed() bool
	CanTakeNewRequest() bool
}

func newClientSession(conn net.Conn, protocol byte) (abstractSession, error) {
	switch protocol {
	case ProtocolH2Mux:
		session, err := newH2MuxClient(conn)
		if err != nil {
			return nil, err
		}
		return session, nil
	case ProtocolSmux:
		watched := newHSmux(conn)       //H: see h_smux.go
		watched.silence = NewHSilence() //H
		client, err := smux.Client(watched, smuxConfig())
		if err != nil {
			return nil, err
		}
		return &smuxSession{client, watched}, nil
	case ProtocolYAMux:
		checkYAMuxConn(conn)
		config := yaMuxConfig()                                              //H
		conn, consumed, window := HWrapYamuxClient(conn)                     //H
		config.MaxStreamWindowSize = max(config.MaxStreamWindowSize, window) //H
		client, err := yamux.Client(conn, config)                            //H
		if err != nil {
			return nil, err
		}
		return &yamuxSession{client, consumed}, nil
	case ProtocolRMux:
		silence := NewHSilence()                                               //H
		client, err := rmux.Client(&hSilenceConn{conn, silence}, rmuxConfig()) //H
		if err != nil {
			return nil, err
		}
		return &rmuxSession{client, silence}, nil //H
	default:
		return nil, E.New("unexpected protocol ", protocol)
	}
}

func newServerSession(conn net.Conn, protocol byte) (abstractSession, error) {
	switch protocol {
	case ProtocolH2Mux:
		return newH2MuxServer(conn), nil
	case ProtocolSmux:
		watched := newHSmux(conn) //H: see h_smux.go
		client, err := smux.Server(watched, smuxConfig())
		if err != nil {
			return nil, err
		}
		return &smuxSession{client, watched}, nil
	case ProtocolYAMux:
		checkYAMuxConn(conn)
		client, err := yamux.Server(conn, yaMuxConfig())
		if err != nil {
			return nil, err
		}
		return &yamuxSession{client, nil}, nil
	case ProtocolRMux:
		client, err := rmux.Server(conn, rmuxConfig())
		if err != nil {
			return nil, err
		}
		return &rmuxSession{client, nil}, nil //H
	default:
		return nil, E.New("unexpected protocol ", protocol)
	}
}

func checkYAMuxConn(conn net.Conn) {
	if conn.LocalAddr() == nil || conn.RemoteAddr() == nil {
		panic("found net.Conn with nil addr: " + reflect.TypeOf(conn).String())
	}
}

var _ abstractSession = (*smuxSession)(nil)

type smuxSession struct {
	*smux.Session
	watched *hSmux //H
}

func (s *smuxSession) silent() bool { return s.watched.silence.Silent() } //H

func (s *smuxSession) Open() (net.Conn, error) {
	stream, err := s.OpenStream()
	if err != nil {
		return nil, err
	}
	return s.watched.stream(stream), nil //H
}

func (s *smuxSession) Accept() (net.Conn, error) {
	stream, err := s.AcceptStream()
	if err != nil {
		return nil, err
	}
	return s.watched.stream(stream), nil //H
}

func (s *smuxSession) CanTakeNewRequest() bool {
	return true
}

type yamuxSession struct {
	*yamux.Session
	consumed func(id uint32, n int) //H: see HWrapYamuxClient, or nil
}

func (y *yamuxSession) Open() (net.Conn, error) {
	stream, err := y.OpenStream()
	if err != nil {
		return nil, err
	}
	return &yamuxWrapStream{stream, y.consumed}, nil //H
}

func (y *yamuxSession) Accept() (net.Conn, error) {
	stream, err := y.AcceptStream()
	if err != nil {
		return nil, err
	}
	return &yamuxWrapStream{stream, y.consumed}, nil //H
}

func (y *yamuxSession) CanTakeNewRequest() bool {
	return true
}

type yamuxWrapStream struct {
	*yamux.Stream
	consumed func(id uint32, n int) //H
}

func (w *yamuxWrapStream) Read(p []byte) (n int, err error) {
	n, err = w.Stream.Read(p)
	if n > 0 && w.consumed != nil { //H
		w.consumed(w.StreamID(), n) //H
	} //H
	return n, wrapYAMuxError(err)
}

func (w *yamuxWrapStream) Write(p []byte) (n int, err error) {
	n, err = w.Stream.Write(p)
	return n, wrapYAMuxError(err)
}

func (w *yamuxWrapStream) CloseWrite() error {
	// yamux.Stream.Close() implements half-close semantics:
	// sends FIN, state becomes streamLocalClose, can still read
	return w.Stream.Close()
}

func (w *yamuxWrapStream) Upstream() any {
	return w.Stream
}

func wrapYAMuxError(err error) error {
	if err == yamux.ErrStreamClosed {
		return io.EOF
	}
	return err
}

func smuxConfig() *smux.Config {
	config := smux.DefaultConfig()
	config.KeepAliveDisabled = true
	config.MaxReceiveBuffer = hSmuxBuffer(config.MaxReceiveBuffer) //H: see h_smux.go
	return config
}

var _ abstractSession = (*rmuxSession)(nil)

type rmuxSession struct {
	*rmux.Session
	silence *HSilence //H: see h_silence.go, nil on a server
}

func (s *rmuxSession) silent() bool { return s.silence.Silent() } //H

func (s *rmuxSession) Open() (net.Conn, error) {
	stream, err := s.OpenStream() //H
	if err != nil {               //H
		return nil, err //H
	} //H
	return &hRmuxStream{stream, s.silence.Open()}, nil //H
}

func (s *rmuxSession) Accept() (net.Conn, error) {
	return s.AcceptStream()
}

func (s *rmuxSession) CanTakeNewRequest() bool {
	return true
}

func rmuxConfig() *rmux.Config {
	config := rmux.DefaultConfig()
	config.KeepAliveDisabled = true
	return config
}

func yaMuxConfig() *yamux.Config {
	config := yamux.DefaultConfig()
	config.LogOutput = io.Discard
	config.StreamCloseTimeout = TCPTimeout
	config.StreamOpenTimeout = TCPTimeout
	config.MaxStreamWindowSize = hYamuxStreamWindow() //H: see h_yamux.go
	return config
}
