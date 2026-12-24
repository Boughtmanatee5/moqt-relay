package moqtransport

import (
	"context"
	"fmt"
	"math"
	"net"
	"time"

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

// SetPriority does nothing: webtransport-go v0.13 has no stream priority
// API. Priority for WebTransport is session-level in the draft
// (quic-go/webtransport-go#315), so a per-stream passthrough isn't a given.
func (s *webtransportStream) SetPriority(int8, bool) {}

func (s *webtransportStream) SetWriteDeadline(t time.Time) error {
	return s.stream.SetWriteDeadline(t)
}

func (s *webtransportStream) Context() context.Context {
	return s.stream.Context()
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

func (s *webtransportSendStream) Close() error {
	return s.stream.Close()
}

func (s *webtransportSendStream) Reset(code uint32) {
	s.stream.CancelWrite(webtransport.StreamErrorCode(code))
}

// SetPriority does nothing; see webtransportStream.SetPriority.
func (s *webtransportSendStream) SetPriority(int8, bool) {}

func (s *webtransportSendStream) SetWriteDeadline(t time.Time) error {
	return s.stream.SetWriteDeadline(t)
}

func (s *webtransportSendStream) Context() context.Context {
	return s.stream.Context()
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

type webtransportSession struct {
	session *webtransport.Session
}

func (c *webtransportSession) AcceptUniStream(ctx context.Context) (ReceiveStream, error) {
	rs, err := c.session.AcceptUniStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed accepting uni stream %w", err)
	}
	return &webtransportReceiveStream{stream: rs}, nil
}

func (c *webtransportSession) AcceptBidiStream(ctx context.Context) (Stream, error) {
	s, err := c.session.AcceptStream(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed accepting bidi stream %w", err)
	}
	return &webtransportStream{stream: s}, nil
}

func (c *webtransportSession) OpenStream() (Stream, error) {
	s, err := c.session.OpenStream()
	if err != nil {
		return nil, fmt.Errorf("failed opening stream %w", err)
	}
	return &webtransportStream{stream: s}, nil
}

func (c *webtransportSession) OpenStreamSync(ctx context.Context) (Stream, error) {
	s, err := c.session.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed opening stream %w", err)
	}
	return &webtransportStream{stream: s}, nil
}

func (c *webtransportSession) OpenUniStream() (SendStream, error) {
	s, err := c.session.OpenUniStream()
	if err != nil {
		return nil, fmt.Errorf("failed opening uni stream %w", err)
	}
	return &webtransportSendStream{stream: s}, nil
}

func (c *webtransportSession) OpenUniStreamSync(ctx context.Context) (SendStream, error) {
	s, err := c.session.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed opening uni stream %w", err)
	}
	return &webtransportSendStream{stream: s}, nil
}

func (c *webtransportSession) SendDatagram(b []byte) error {
	return c.session.SendDatagram(b)
}
func (c *webtransportSession) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	return c.session.ReceiveDatagram(ctx)
}

func (c *webtransportSession) NegotiatedALPN() string {
	return c.session.SessionState().ApplicationProtocol
}

func (c *webtransportSession) Context() context.Context {
	return c.session.Context()
}
func (c *webtransportSession) RemoteAddr() net.Addr {
	return c.session.RemoteAddr()
}
func (c *webtransportSession) CloseWithError(code uint64, reason string) error {
	if code > math.MaxUint32 { // webtransport.SessionErrorCode is uint32
		return &CodeRangeError{Code: code, Max: math.MaxUint32}
	}
	return c.session.CloseWithError(webtransport.SessionErrorCode(code), reason)
}

func NewWebTransportSession(sess *webtransport.Session) Session {
	return &webtransportSession{session: sess}
}
