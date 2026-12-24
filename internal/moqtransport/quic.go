package moqtransport

import (
	"context"
	"fmt"
	"net"
	"time"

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

func (s *quicStream) SetPriority(urgency int8, incremental bool) {
	s.stream.SetPriority(urgency, incremental)
}

func (s *quicStream) SetWriteDeadline(t time.Time) error {
	return s.stream.SetWriteDeadline(t)
}

func (s *quicStream) Context() context.Context {
	return s.stream.Context()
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

func (s *quicSendStream) Close() error {
	return s.stream.Close()
}

func (s *quicSendStream) Reset(code uint32) {
	s.stream.CancelWrite(quic.StreamErrorCode(code))
}

func (s *quicSendStream) SetPriority(urgency int8, incremental bool) {
	s.stream.SetPriority(urgency, incremental)
}

func (s *quicSendStream) SetWriteDeadline(t time.Time) error {
	return s.stream.SetWriteDeadline(t)
}

func (s *quicSendStream) Context() context.Context {
	return s.stream.Context()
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

type quicSession struct {
	conn *quic.Conn
}

func (c *quicSession) AcceptUniStream(ctx context.Context) (ReceiveStream, error) {
	rs, err := c.conn.AcceptUniStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed accepting uni stream %w", err)
	}
	return &quicReceiveStream{stream: rs}, nil
}

func (c *quicSession) AcceptBidiStream(ctx context.Context) (Stream, error) {
	s, err := c.conn.AcceptStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed accepting bidi stream %w", err)
	}
	return &quicStream{stream: s}, nil
}

func (c *quicSession) OpenStream() (Stream, error) {
	s, err := c.conn.OpenStream()
	if err != nil {
		return nil, fmt.Errorf("failed opening stream %w", err)
	}
	return &quicStream{stream: s}, nil
}

func (c *quicSession) OpenStreamSync(ctx context.Context) (Stream, error) {
	s, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed opening stream %w", err)
	}
	return &quicStream{stream: s}, nil
}

func (c *quicSession) OpenUniStream() (SendStream, error) {
	s, err := c.conn.OpenUniStream()
	if err != nil {
		return nil, fmt.Errorf("failed opening uni stream %w", err)
	}
	return &quicSendStream{stream: s}, nil
}

func (c *quicSession) OpenUniStreamSync(ctx context.Context) (SendStream, error) {
	s, err := c.conn.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed opening uni stream %w", err)
	}
	return &quicSendStream{stream: s}, nil
}

func (c *quicSession) SendDatagram(b []byte) error {
	return c.conn.SendDatagram(b)
}
func (c *quicSession) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	return c.conn.ReceiveDatagram(ctx)
}

func (c *quicSession) NegotiatedALPN() string {
	return c.conn.ConnectionState().TLS.NegotiatedProtocol
}
func (c *quicSession) Context() context.Context {
	return c.conn.Context()
}
func (c *quicSession) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

// maxVarint is the largest value a QUIC varint can encode (RFC 9000 §16).
const maxVarint = 1<<62 - 1

func (c *quicSession) CloseWithError(code uint64, reason string) error {
	if code > maxVarint {
		return &CodeRangeError{Code: code, Max: maxVarint}
	}
	return c.conn.CloseWithError(quic.ApplicationErrorCode(code), reason)
}

func NewQUICSession(conn *quic.Conn) Session {
	return &quicSession{conn: conn}
}
