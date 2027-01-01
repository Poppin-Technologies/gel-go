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
	"bytes"
	"context"
	"errors"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/geldata/gel-go/gelcfg"
	"github.com/geldata/gel-go/gelerr"
	types "github.com/geldata/gel-go/geltypes"
	"github.com/geldata/gel-go/internal/buff"
	"github.com/geldata/gel-go/internal/codecs"
)

// Every entry point of the client borrows a connection and gives it back. A
// call that never returns, a panic or a runtime.Goexit between the two, used
// to skip the give-back: the pool's slot was gone until the process
// restarted. These tests run on a pool of ONE connection, so a lost slot
// shows at the next statement.

// readingCrash is what crashingDecoder panics with.
const readingCrash = "crash in the reading code"

// crashingDecoder stands in for a bug in the client's reading code, the way
// the missing decoder of a changed layout was one (answer.go): it panics on
// the first row.
type crashingDecoder struct{}

func (crashingDecoder) DescriptorID() types.UUID { return codecs.BytesID }

func (crashingDecoder) Decode(*buff.Reader, unsafe.Pointer) error {
	panic(readingCrash)
}

// storedAnswer is one row, "stored", and the end of the answer.
func storedAnswer() [][]byte {
	return [][]byte{rowMsg("stored"), completeMsg(), drainTestReady}
}

// wantNextStatementAnswered runs one more statement on the pool.
func wantNextStatementAnswered(t *testing.T, p *Pool) {
	t.Helper()
	var value string
	if err := poolQuery(t, p, "QuerySingle", &value, nil); err != nil {
		t.Fatalf("the statement after it got %v: "+
			"the pool's one connection is lost", err)
	}
	if value != "stored" {
		t.Fatalf("the statement after it read %q, want %q", value, "stored")
	}
}

// TestCrashInTheReadingCodeCostsNoConnection: the client panics while it
// reads a row. The panic reaches the caller as it was, the connection is
// closed under its own reason, and the next statement on the same pool is
// answered on a new one.
func TestCrashInTheReadingCodeCostsNoConnection(t *testing.T) {
	p, _ := newPlayedPool(t, protocolVersion3p0,
		func(server net.Conn) { play(server, storedAnswer()) },
		func(server net.Conn) { play(server, storedAnswer()) },
	)

	before := Stats()
	crash := func() (crash interface{}) {
		defer func() { crash = recover() }()
		var row []byte
		return poolQuery(t, p, "QuerySingle", &row, crashingDecoder{})
	}()
	if crash != readingCrash {
		t.Fatalf("the caller got %v, want the crash as it was: %q",
			crash, readingCrash)
	}

	wantNextStatementAnswered(t, p)
	wantOnlyClose(t, &before, ClosePanic)
}

// TestCallThatNeverReturnsInATxBlockCostsNoConnection: the caller's own code
// panics inside a transaction block, or ends its goroutine there. The
// connection is closed at once, so the database drops the transaction that
// nobody will end, and the next statement on the same pool is answered.
func TestCallThatNeverReturnsInATxBlockCostsNoConnection(t *testing.T) {
	const blockCrash = "crash in the caller's block"
	cfg := &QueryConfig{
		TxOptions:    gelcfg.NewTxOptions(),
		RetryOptions: gelcfg.NewRetryOptions(),
	}

	ends := []struct {
		name  string
		block types.TxBlock
		crash interface{}
	}{
		{
			"a panic",
			func(context.Context, types.Tx) error { panic(blockCrash) },
			blockCrash,
		},
		{
			"a Goexit",
			func(context.Context, types.Tx) error {
				runtime.Goexit()
				return nil
			},
			nil,
		},
	}

	for _, end := range ends {
		t.Run(end.name, func(t *testing.T) {
			// The first connection answers START TRANSACTION and says
			// when the client closes it.
			hungUp := make(chan struct{})
			p, _ := newPlayedPool(t, protocolVersion3p0,
				func(server net.Conn) {
					go func() {
						defer close(hungUp)
						buf := make([]byte, 64*1024)
						for {
							if _, err := server.Read(buf); err != nil {
								return
							}
							_, _ = server.Write(completeMsg())
							_, _ = server.Write(drainTestReady)
						}
					}()
				},
				func(server net.Conn) { play(server, storedAnswer()) },
			)

			// The call gets a goroutine of its own: a Goexit ends it.
			before := Stats()
			var returned atomic.Bool
			crash := make(chan interface{}, 1)
			go func() {
				defer func() { crash <- recover() }()
				ctx, cancel := context.WithTimeout(
					context.Background(), time.Second)
				defer cancel()
				_ = p.With(ctx, func(conn *PoolConn) error {
					return conn.Tx(ctx, end.block, nil, cfg)
				})
				returned.Store(true)
			}()
			if got := <-crash; got != end.crash || returned.Load() {
				t.Fatalf("the call ended with %v (returned: %v), want %v "+
					"to reach the caller", got, returned.Load(), end.crash)
			}

			wantNextStatementAnswered(t, p)
			select {
			case <-hungUp:
			case <-time.After(time.Second):
				t.Fatal("the connection is still open: the database " +
					"keeps a transaction that nobody will end")
			}
			wantOnlyClose(t, &before, ClosePanic)
		})
	}
}

// lateCrashDecoder is crashingDecoder that waits for the rest of the answer
// to arrive before it panics.
type lateCrashDecoder struct{ arrived <-chan struct{} }

func (lateCrashDecoder) DescriptorID() types.UUID { return codecs.BytesID }

func (d lateCrashDecoder) Decode(*buff.Reader, unsafe.Pointer) error {
	select {
	case <-d.arrived:
	case <-time.After(2 * time.Second):
	}
	panic(readingCrash)
}

// socketReaders counts the goroutines of the process that read a
// connection's socket (soc.Read).
func socketReaders() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return bytes.Count(buf[:n], []byte("/internal/soc.Read("))
		}
		buf = make([]byte, 2*len(buf))
	}
}

// TestCrashInTheReadingCodeLeavesNoSocketReaderBehind: the client panics
// on the first row while more of the answer waits to be read. The panic
// takes the reader with it, so nobody takes what the socket still delivers:
// the goroutine that reads the socket stayed parked on its full channel for
// good, with the connection's read buffers, one more for every such crash.
// Now what is left is read and dropped, and that goroutine leaves.
func TestCrashInTheReadingCodeLeavesNoSocketReaderBehind(t *testing.T) {
	// The server sends the answer in three writes and says when the last
	// one was taken. The second is then in the reader's channel for sure:
	// the socket's goroutine hands it over before it takes the third.
	arrived := make(chan struct{})
	p, _ := newPlayedPool(t, protocolVersion3p0,
		func(server net.Conn) {
			go func() {
				buf := make([]byte, 64*1024)
				if _, err := server.Read(buf); err != nil {
					return
				}
				for _, m := range storedAnswer() {
					if _, err := server.Write(m); err != nil {
						return
					}
				}
				close(arrived)
			}()
		},
	)

	before := socketReaders() // nothing is dialled yet
	crash := func() (crash interface{}) {
		defer func() { crash = recover() }()
		var row []byte
		decoder := lateCrashDecoder{arrived}
		return poolQuery(t, p, "QuerySingle", &row, decoder)
	}()
	if crash != readingCrash {
		t.Fatalf("the caller got %v, want the crash as it was: %q",
			crash, readingCrash)
	}

	for wait := 0; socketReaders() > before; wait++ {
		if wait == 200 {
			t.Fatalf("%d goroutine(s) still read the socket of the "+
				"connection that crashed", socketReaders()-before)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestTxBlockThatRecoversACrashOfItsStatementEndsAtOnce: a transaction
// block recovers the panic of one of its statements and returns without an
// error. The reader is gone with the panic. COMMIT used to wait for it
// until the ctx ended, for good with a ctx that has no deadline. Now the
// connection is closed where the statement crashed, and the transaction
// ends at once with the connection's error.
func TestTxBlockThatRecoversACrashOfItsStatementEndsAtOnce(t *testing.T) {
	c, server := newPlayedConn(t, protocolVersion3p0)
	play(server, [][]byte{completeMsg(), drainTestReady}, storedAnswer())

	var row []byte
	cfg := primePlayed(
		t, c.cacheCollection, "QuerySingle", &row, 1, crashingDecoder{})
	cfg.TxOptions = gelcfg.NewTxOptions()
	block := func(ctx context.Context, tx types.Tx) (err error) {
		defer func() {
			if recover() == nil {
				err = errors.New("the statement did not crash")
			}
		}()
		return tx.QuerySingle(ctx, playedCmd, &row)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Tx(ctx, block, nil, cfg)

	var gelErr gelerr.Error
	if ctx.Err() != nil || !errors.As(err, &gelErr) ||
		!gelErr.Category(gelerr.ClientConnectionError) {
		t.Fatalf("got %v (its ctx: %v), want the connection's error "+
			"before the ctx ends", err, ctx.Err())
	}
}
