package moqtransport

import (
	"context"
	"fmt"
	"net"

	"github.com/quic-go/webtransport-go"
)

type webtransportStream struct {
	stream *webtransport.Stream
}

func (s *webtransportStream) Read(b []byte) (int, error) {
	return s.stream.Read(b)
}

func (s *webtransportStream) Write(b []byte) (int, error) {
	return s.stream.Write(b)
}

func (s *webtransportStream) Close() error {
	return s.stream.Close()
}

func (s *webtransportStream) Reset(code uint32) {
	s.stream.CancelWrite(webtransport.StreamErrorCode(code))
}

func (s *webtransportStream) Stop(code uint32) {
	s.stream.CancelRead(webtransport.StreamErrorCode(code))
}

func (s *webtransportStream) StreamID() uint64 {
	return uint64(s.stream.StreamID())
}

type webtransportSendStream struct {
	stream *webtransport.SendStream
}

func (s *webtransportSendStream) Write(b []byte) (int, error) {
	return s.stream.Write(b)
}

func (s *webtransportSendStream) Reset(code uint32) {
	s.stream.CancelWrite(webtransport.StreamErrorCode(code))
}

func (s *webtransportSendStream) StreamID() uint64 {
	return uint64(s.stream.StreamID())
}

type webtransportReceiveStream struct {
	stream *webtransport.ReceiveStream
}

func (rs *webtransportReceiveStream) Read(b []byte) (int, error) {
	return rs.stream.Read(b)
}

func (rs *webtransportReceiveStream) Stop(code uint32) {
	rs.stream.CancelRead(webtransport.StreamErrorCode(code))
}

func (rs *webtransportReceiveStream) StreamID() uint64 {
	return uint64(rs.stream.StreamID())
}

type webtransportConn struct {
	session *webtransport.Session
}

func (c *webtransportConn) AcceptUniStream(ctx context.Context) (ReceiveStream, error) {
	rs, err := c.session.AcceptUniStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed accepting uni stream %w", err)
	}
	return &webtransportReceiveStream{stream: rs}, nil
}

func (c *webtransportConn) AcceptBidiStream(ctx context.Context) (Stream, error) {
	s, err := c.session.AcceptStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed accepting bidi stream %w", err)
	}
	return &webtransportStream{stream: s}, nil
}

func (c *webtransportConn) OpenStream() (Stream, error) {
	s, err := c.session.OpenStream()
	if err != nil {
		return nil, fmt.Errorf("failed opening stream %w", err)
	}
	return &webtransportStream{stream: s}, nil
}

func (c *webtransportConn) OpenStreamSync(ctx context.Context) (Stream, error) {
	s, err := c.session.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed opening stream %w", err)
	}
	return &webtransportStream{stream: s}, nil
}

func (c *webtransportConn) OpenUniStream() (SendStream, error) {
	s, err := c.session.OpenUniStream()
	if err != nil {
		return nil, fmt.Errorf("failed opening uni stream %w", err)
	}
	return &webtransportSendStream{stream: s}, nil
}

func (c *webtransportConn) OpenUniStreamSync(ctx context.Context) (SendStream, error) {
	s, err := c.session.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed opening uni stream %w", err)
	}
	return &webtransportSendStream{stream: s}, nil
}

func (c *webtransportConn) SendDatagram(b []byte) error {
	return c.session.SendDatagram(b)
}
func (c *webtransportConn) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	return c.session.ReceiveDatagram(ctx)
}

func (c *webtransportConn) NegotiatedALPN() string {
	return c.session.SessionState().ApplicationProtocol
}

func (c *webtransportConn) Context() context.Context {
	return c.session.Context()
}
func (c *webtransportConn) RemoteAddr() net.Addr {
	return c.session.RemoteAddr()
}
func (c *webtransportConn) CloseWithError(errCode uint64, desc string) error {
	return c.session.CloseWithError(webtransport.SessionErrorCode(errCode), desc)
}

func NewWebTransportConnection(sess *webtransport.Session) Connection {
	return &webtransportConn{session: sess}
}
