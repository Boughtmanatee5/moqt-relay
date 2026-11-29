package moqtransport

import (
	"context"
	"io"
	"net"
)

type ReceiveStream interface {
	io.Reader
	Stop(uint32)
	StreamID() uint64
}

type SendStream interface {
	io.Writer
	Reset(uint32)
	StreamID() uint64
}

type Stream interface {
	ReceiveStream
	SendStream
}

type Connection interface {
	AcceptUniStream(context.Context) (ReceiveStream, error)
	AcceptBidiStream(context.Context) (Stream, error)
	OpenStream() (Stream, error)
	OpenStreamSync(context.Context) (Stream, error)
	OpenUniStream() (SendStream, error)
	OpenUniStreamSync(context.Context) (SendStream, error)
	SendDatagram([]byte) error
	ReceiveDatagram(context.Context) ([]byte, error)

	NegotiatedALPN() string
	Context() context.Context
	RemoteAddr() net.Addr
	CloseWithError(uint64, string) error
}
