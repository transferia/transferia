package sourcecheck

import (
	"io"
	"net"
)

var (
	_ io.Reader     = (*observedReader)(nil)
	_ net.Conn      = (*observedConn)(nil)
	_ io.ReadCloser = (*observedBody)(nil)
)

type observedReader struct {
	reader io.Reader
	check  *Check
}

func (r observedReader) Read(buf []byte) (int, error) {
	n, err := r.reader.Read(buf)
	if n > 0 {
		r.check.RecordResponse()
	}
	return n, err
}

// ObserveReads records successful reads at the transport boundary.
func (row *Check) ObserveReads(reader io.Reader) io.Reader {
	return observedReader{reader: reader, check: row}
}

type observedConn struct {
	net.Conn
	reader io.Reader
}

func (c observedConn) Read(buf []byte) (int, error) {
	return c.reader.Read(buf)
}

func (row *Check) ObserveConnection(conn net.Conn) net.Conn {
	return observedConn{Conn: conn, reader: row.ObserveReads(conn)}
}

type observedBody struct {
	io.Reader
	io.Closer
}

func (row *Check) ObserveBody(body io.ReadCloser) io.ReadCloser {
	return observedBody{Reader: row.ObserveReads(body), Closer: body}
}
