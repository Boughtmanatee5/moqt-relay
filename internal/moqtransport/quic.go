package moqtransport

import (
	"context"
	"fmt"
	"net"

	"github.com/quic-go/quic-go"
)

type quicStream struct {
	stream *quic.Stream
}

func (s *quicStream) Read(b []byte) (int, error) {
	return s.stream.Read(b)
}

func (s *quicStream) Write(b []byte) (int, error) {
	return s.stream.Write(b)
}

func (s *quicStream) Close() error {
	return s.stream.Close()
}

func (s *quicStream) Reset(code uint32) {
	s.stream.CancelWrite(quic.StreamErrorCode(code))
}

func (s *quicStream) Stop(code uint32) {
	s.stream.CancelRead(quic.StreamErrorCode(code))
}

func (s *quicStream) StreamID() uint64 {
	return uint64(s.stream.StreamID())
}

type quicSendStream struct {
	stream *quic.SendStream
}

func (s *quicSendStream) Write(b []byte) (int, error) {
	return s.stream.Write(b)
}

func (s *quicSendStream) Reset(code uint32) {
	s.stream.CancelWrite(quic.StreamErrorCode(code))
}

func (s *quicSendStream) StreamID() uint64 {
	return uint64(s.stream.StreamID())
}

type quicReceiveStream struct {
	stream *quic.ReceiveStream
}

func (rs *quicReceiveStream) Read(b []byte) (int, error) {
	return rs.stream.Read(b)
}

func (rs *quicReceiveStream) Stop(code uint32) {
	rs.stream.CancelRead(quic.StreamErrorCode(code))
}

func (rs *quicReceiveStream) StreamID() uint64 {
	return uint64(rs.stream.StreamID())
}

type quicConnection struct {
	conn *quic.Conn
}

func (c *quicConnection) AcceptUniStream(ctx context.Context) (ReceiveStream, error) {
	rs, err := c.conn.AcceptUniStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed accepting uni stream %w", err)
	}
	return &quicReceiveStream{stream: rs}, nil
}

func (c *quicConnection) AcceptBidiStream(ctx context.Context) (Stream, error) {
	s, err := c.conn.AcceptStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed accepting bidi stream %w", err)
	}
	return &quicStream{stream: s}, nil
}

func (c *quicConnection) OpenStream() (Stream, error) {
	s, err := c.conn.OpenStream()
	if err != nil {
		return nil, fmt.Errorf("failed opening stream %w", err)
	}
	return &quicStream{stream: s}, nil
}

func (c *quicConnection) OpenStreamSync(ctx context.Context) (Stream, error) {
	s, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed opening stream %w", err)
	}
	return &quicStream{stream: s}, nil
}

func (c *quicConnection) OpenUniStream() (SendStream, error) {
	s, err := c.conn.OpenUniStream()
	if err != nil {
		return nil, fmt.Errorf("failed opening uni stream %w", err)
	}
	return &quicSendStream{stream: s}, nil
}

func (c *quicConnection) OpenUniStreamSync(ctx context.Context) (SendStream, error) {
	s, err := c.conn.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed opening uni stream %w", err)
	}
	return &quicSendStream{stream: s}, nil
}

func (c *quicConnection) SendDatagram(b []byte) error {
	return c.conn.SendDatagram(b)
}
func (c *quicConnection) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	return c.conn.ReceiveDatagram(ctx)
}

func (c *quicConnection) NegotiatedALPN() string {
	return c.conn.ConnectionState().TLS.NegotiatedProtocol
}
func (c *quicConnection) Context() context.Context {
	return c.conn.Context()
}
func (c *quicConnection) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}
func (c *quicConnection) CloseWithError(errCode uint64, desc string) error {
	return c.conn.CloseWithError(quic.ApplicationErrorCode(errCode), desc)
}

func NewQuicConnection(conn *quic.Conn) Connection {
	return &quicConnection{conn: conn}
}
