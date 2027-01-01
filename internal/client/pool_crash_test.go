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
	"context"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/geldata/gel-go/gelcfg"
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
