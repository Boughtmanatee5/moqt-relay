package moqtransport

import (
	"errors"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/webtransport-go"
)

// StreamErrorCode returns the application error code of a stream reset or
// STOP_SENDING from either transport's error, and whether the peer sent it
// (rather than our own side). ok is false for any other error.
func StreamErrorCode(err error) (code uint64, remote bool, ok bool) {
	if streamErr, isQUIC := errors.AsType[*quic.StreamError](err); isQUIC {
		return uint64(streamErr.ErrorCode), streamErr.Remote, true
	}
	if streamErr, isWT := errors.AsType[*webtransport.StreamError](err); isWT {
		return uint64(streamErr.ErrorCode), streamErr.Remote, true
	}
	return 0, false, false
}
