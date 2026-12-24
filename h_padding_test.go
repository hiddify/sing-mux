package mux

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"

	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
)

// hDirtyPool leaves data in the pooled buffers, as every connection does.
func hDirtyPool() {
	var buffers []*buf.Buffer
	for size := 256; size <= 4096; size *= 2 {
		for range 64 {
			buffer := buf.NewSize(size)
			copy(buffer.FreeBytes(), bytes.Repeat([]byte("s"), size))
			buffers = append(buffers, buffer)
		}
	}
	buf.ReleaseMulti(buffers)
}

type hRecordConn struct {
	net.Conn
	data bytes.Buffer
}

func (c *hRecordConn) Write(p []byte) (int, error) { return c.data.Write(p) }

// Padding was whatever the pooled buffer held before: data of other connections went to the server.
func TestH_PaddingLeaksNothing(t *testing.T) {
	check := func(name string, padding []byte) {
		if len(padding) < 256 {
			t.Fatal(name, ": no padding: ", len(padding))
		}
		if bytes.IndexByte(padding, 's') >= 0 {
			t.Fatal(name, ": the padding holds old data")
		}
	}
	for range 20 {
		hDirtyPool()
		request := EncodeRequest(Request{Version: Version1, Padding: true}, nil)
		check("request", request.Bytes()[5:])
		request.Release()

		hDirtyPool()
		record := new(hRecordConn)
		conn := &paddingConn{ExtendedConn: bufio.NewExtendedConn(record)}
		if _, err := conn.Write([]byte("data")); err != nil {
			t.Fatal(err)
		}
		check("write", record.data.Bytes()[8:])

		hDirtyPool()
		record = new(hRecordConn)
		conn = &paddingConn{ExtendedConn: bufio.NewExtendedConn(record)}
		buffer := buf.NewSize(2048)
		buffer.Resize(conn.FrontHeadroom(), 0)
		buffer.Write([]byte("data"))
		if err := conn.WriteBuffer(buffer); err != nil {
			t.Fatal(err)
		}
		check("buffer", record.data.Bytes()[8:])

		hDirtyPool()
		record = new(hRecordConn)
		vectorised := &vectorisedPaddingConn{paddingConn{ExtendedConn: bufio.NewExtendedConn(record)}, bufio.NewVectorisedWriter(record)}
		if err := vectorised.WriteVectorised([]*buf.Buffer{buf.As([]byte("data"))}); err != nil {
			t.Fatal(err)
		}
		sent := record.data.Bytes()
		check("vectorised", sent[8:])
		if int(binary.BigEndian.Uint16(sent[2:])) != len(sent)-8 {
			t.Fatal("padding length")
		}
	}
}
