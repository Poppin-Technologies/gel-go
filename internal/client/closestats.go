// This source file is part of the Gel open source project.
//
// Copyright Gel Data Inc. and the Gel authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gel

import (
	"errors"
	"io"
	"os"
	"sync/atomic"
	"syscall"

	"github.com/geldata/gel-go/gelerr"
)

// Why this file exists (Poppin fork, 2026-12-23). The 2026-11-02 storm
// replay ended with a question: a warm pool that trimmed nothing still
// dialled about 490 times a minute per process, so connections were being
// closed somewhere Stats() did not look. Every place that can close an
// established connection now gives its name, and the first place to close
// a socket is counted once in Stats().Closes. The counters change nothing
// in what the client does.

// CloseReason names the place that closed an established connection first.
// It indexes ConnectionStats.Closes.
type CloseReason int

const (
	// CloseOther is a path with no name of its own.
	CloseOther CloseReason = iota
	// CloseReadTimeout is a socket read that hit its deadline: the drain
	// budget of an abandoned reply, or a query's backstop.
	CloseReadTimeout
	// CloseServerClosed is a read that met EOF, a reset or the kernel's own
	// timeout for a peer that vanished: the server, or the network on the
	// way, ended the connection.
	CloseServerClosed
	// CloseReadError is any other read error.
	CloseReadError
	// CloseWriteError is a failed write.
	CloseWriteError
	// CloseDeadlineError is a socket deadline that could not be set.
	CloseDeadlineError
	// CloseReaderSignal is acquireReader giving up because its ctx ended
	// before the hand-off signal could be sent.
	CloseReaderSignal
	// CloseReaderWait is acquireReader giving up because its ctx ended
	// while it waited for the reader, for example behind a drain.
	CloseReaderWait
	// CloseIdleLoop is the idle read loop meeting a protocol error.
	CloseIdleLoop
	// CloseDrainProtocol is a drain that met a protocol error. A drain that
	// overran its budget counts under CloseReadTimeout and one cut short
	// by its next acquirer under CloseReaderWait; DrainFailures counts all
	// three.
	CloseDrainProtocol
	// CloseTxAbandoned is a commit or rollback that got no server answer.
	CloseTxAbandoned
	// ClosePoolError is Pool.Release closing a connection that was still
	// open because its query returned a connection error.
	ClosePoolError
	// ClosePoolIdle is the pool's idle timer.
	ClosePoolIdle
	// ClosePoolTrim is a release into a full idle list.
	ClosePoolTrim
	// ClosePoolShutdown is Pool.Close.
	ClosePoolShutdown
	// ClosePanic is Pool.With closing the connection of a call that never
	// returned: a panic in the client's reading code or in the caller's Tx
	// block, or a runtime.Goexit there.
	ClosePanic

	// NumCloseReasons is the length of ConnectionStats.Closes.
	NumCloseReasons
)

var closeReasonNames = [NumCloseReasons]string{
	CloseOther:         "other",
	CloseReadTimeout:   "read_timeout",
	CloseServerClosed:  "server_closed",
	CloseReadError:     "read_error",
	CloseWriteError:    "write_error",
	CloseDeadlineError: "deadline_error",
	CloseReaderSignal:  "reader_signal",
	CloseReaderWait:    "reader_wait",
	CloseIdleLoop:      "idle_loop",
	CloseDrainProtocol: "drain_protocol",
	CloseTxAbandoned:   "tx_abandoned",
	ClosePoolError:     "pool_error",
	ClosePoolIdle:      "pool_idle",
	ClosePoolTrim:      "pool_trim",
	ClosePoolShutdown:  "pool_shutdown",
	ClosePanic:         "panic",
}

// String is the reason's name in a metrics line.
func (r CloseReason) String() string {
	if r < 0 || r >= NumCloseReasons {
		return "unknown"
	}
	return closeReasonNames[r]
}

// CloseReasons lists every reason in the order of ConnectionStats.Closes.
func CloseReasons() []CloseReason {
	all := make([]CloseReason, NumCloseReasons)
	for i := range all {
		all[i] = CloseReason(i)
	}
	return all
}

// dialReason says who asked reconnect for a connection.
type dialReason int

const (
	// dialGrow: the pool fills an empty slot (newConn).
	dialGrow dialReason = iota
	// dialInPlace: a pooled connection was found dead by its next query
	// (ensureConnection).
	dialInPlace
	// dialRetry: a retry after a connection error (withRetries, Tx).
	dialRetry

	numDialReasons
)

var (
	statConnects          atomic.Int64
	statCloses            [NumCloseReasons]atomic.Int64
	statDialsBy           [numDialReasons]atomic.Int64
	statReleaseErrTimeout atomic.Int64
	statReleaseErrClosed  atomic.Int64
	statReleaseErrFailed  atomic.Int64
	statIdleExpiries      atomic.Int64
)

// readCloseReason sorts a failed read into the reason it is counted under.
// Only a deadline this client set is a read timeout: the kernel's ETIMEDOUT
// also answers Timeout() and means the peer is gone.
func readCloseReason(err error) CloseReason {
	switch {
	case errors.Is(err, os.ErrDeadlineExceeded):
		return CloseReadTimeout
	case errors.Is(err, io.EOF),
		errors.Is(err, io.ErrUnexpectedEOF),
		errors.Is(err, syscall.ECONNRESET),
		errors.Is(err, syscall.ETIMEDOUT):
		return CloseServerClosed
	default:
		return CloseReadError
	}
}

// countReleaseError counts the pool slot Pool.Release empties for err, by
// the class of the connection error.
func countReleaseError(err error) {
	var edbErr gelerr.Error
	if !errors.As(err, &edbErr) {
		return
	}
	switch {
	case edbErr.Category(gelerr.ClientConnectionTimeoutError):
		statReleaseErrTimeout.Add(1)
	case edbErr.Category(gelerr.ClientConnectionClosedError):
		statReleaseErrClosed.Add(1)
	default:
		statReleaseErrFailed.Add(1)
	}
}
