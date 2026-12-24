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
	"fmt"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/geldata/gel-go/geltypes"
	gelint "github.com/geldata/gel-go/internal/client"
)

// slowReplies forwards bytes between a client and the test server and holds
// every server reply back by the current delay: what a server too busy to
// answer looks like from the client's side.
type slowReplies struct {
	l     net.Listener
	delay atomic.Int64 // nanoseconds
}

func newSlowReplies(t *testing.T, host string, port int) *slowReplies {
	t.Helper()
	l, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	p := &slowReplies{l: l}
	target := net.JoinHostPort(host, strconv.Itoa(port))
	go func() {
		for {
			down, err := l.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", target)
			if err != nil {
				_ = down.Close()
				continue
			}
			go func() { // client to server: at once
				_, _ = io.Copy(up, down)
				_ = up.Close()
			}()
			go func() { // server to client: late
				buf := make([]byte, 32*1024)
				for {
					n, err := up.Read(buf)
					if n > 0 {
						time.Sleep(time.Duration(p.delay.Load()))
						if _, e := down.Write(buf[:n]); e != nil {
							break
						}
					}
					if err != nil {
						break
					}
				}
				_ = down.Close()
			}()
		}
	}()
	return p
}

func (p *slowReplies) port() int {
	return p.l.Addr().(*net.TCPAddr).Port
}

// TestTxStartThatOutlivesItsCtxLosesNoWrite: a transaction whose ctx ends
// while START TRANSACTION is still unanswered must not leave its connection
// in the pool. The server starts the transaction all the same. Handed to
// the next caller in that state, the connection takes the caller's write
// into a transaction nobody commits: the write returns no error and is
// gone. (Poppin fork, 2026-12-23: the drain of abandoned replies kept such
// a connection; commit and rollback were covered, start was not.)
func TestTxStartThatOutlivesItsCtxLosesNoWrite(t *testing.T) {
	if opts.Host == "" || opts.Port == 0 {
		t.Skipf("the test server gives no host and port (%q, %d)",
			opts.Host, opts.Port)
	}
	proxy := newSlowReplies(t, opts.Host, opts.Port)
	o := opts
	o.Port = proxy.port()
	o.Concurrency = 1 // one connection: the next caller gets this very one
	c, err := CreateClient(o)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	bg := context.Background()
	if err = c.EnsureConnected(bg); err != nil {
		t.Fatal(err)
	}

	// The answer to START TRANSACTION comes 400 ms late and the ctx is
	// over after 100 ms.
	before := Stats()
	proxy.delay.Store(int64(400 * time.Millisecond))
	ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
	defer cancel()
	err = c.Tx(ctx, func(context.Context, geltypes.Tx) error {
		t.Error("the transaction's body ran after its ctx was over")
		return nil
	})
	proxy.delay.Store(0)
	if err == nil {
		t.Fatal("Tx returned nil with its ctx over")
	}

	// The next caller writes a row and is told it worked.
	name := fmt.Sprintf("tx-start-%d", time.Now().UnixNano())
	err = c.Execute(bg, "INSERT User { name := <str>$0 }", name)
	if err != nil {
		t.Fatalf("the write after the interrupted start failed: %v", err)
	}
	defer func() {
		_ = client.Execute(bg, "DELETE User FILTER .name = <str>$0", name)
	}()

	// Another client, on its own connection, must find the row.
	var rows int64
	err = client.QuerySingle(bg,
		"SELECT count(User FILTER .name = <str>$0)", &rows, name)
	if err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("the write returned no error and %d row exists: it sits "+
			"in the transaction the interrupted start left open", rows)
	}

	after := Stats()
	abandoned := gelint.CloseTxAbandoned
	if d := after.Closes[abandoned] - before.Closes[abandoned]; d != 1 {
		t.Fatalf("CloseTxAbandoned counted %d, want 1: the connection of "+
			"the interrupted start was not given up", d)
	}
}
