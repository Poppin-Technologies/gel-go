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
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/geldata/gel-go/gelcfg"
	types "github.com/geldata/gel-go/geltypes"
	"github.com/geldata/gel-go/internal/buff"
	gelerrint "github.com/geldata/gel-go/internal/gelerr"
	"github.com/geldata/gel-go/internal/soc"
)

// establishedPipe is an autoClosingSocket over an in-memory pipe that
// counts like a connection whose handshake is done. It is closed when the
// test ends, so a goroutine that notices the dead pipe later counts
// nothing in the next test.
func establishedPipe(t *testing.T) (*autoClosingSocket, net.Conn) {
	t.Helper()
	client, server := net.Pipe()
	s := &autoClosingSocket{conn: client}
	s.markEstablished()
	t.Cleanup(func() {
		_ = s.Close()
		_ = server.Close()
	})
	return s, server
}

// establishedIdleConn is a pooled connection at rest (see newIdlePipeConn)
// whose socket counts. Whatever the client writes is read and dropped, the
// way a server takes a Terminate.
func establishedIdleConn(t *testing.T) *protocolConnection {
	t.Helper()
	s, server := establishedPipe(t)
	go func() { _, _ = io.Copy(io.Discard, server) }()
	c := &protocolConnection{
		soc:                 s,
		acquireReaderSignal: make(chan struct{}, 1),
		readerChan:          make(chan *buff.Reader, 1),
	}
	r := buff.NewReader(make(chan *soc.Data, 2))
	if err := c.releaseReader(r); err != nil {
		t.Fatal(err)
	}
	return c
}

// pooled wraps c the way the pool holds a connection.
func pooled(c *protocolConnection) *transactableConn {
	return &transactableConn{reconnectingConn: &reconnectingConn{
		borrowableConn: borrowableConn{conn: c},
	}}
}

// wantOnlyClose fails unless exactly one close was counted since before,
// and under want.
func wantOnlyClose(
	t *testing.T,
	before *ConnectionStats,
	want CloseReason,
) {
	t.Helper()
	after := Stats()
	for _, r := range CloseReasons() {
		n := after.Closes[r] - before.Closes[r]
		switch {
		case r == want && n != 1:
			t.Fatalf("%v counted %d, want 1", r, n)
		case r != want && n != 0:
			t.Fatalf("%v counted %d, want only %v", r, n, want)
		}
	}
}

// TestCloseIsCountedOnceUnderTheFirstCloser: three places close the same
// socket, the first one takes the count, and Open is back where it began.
func TestCloseIsCountedOnceUnderTheFirstCloser(t *testing.T) {
	before := Stats()
	s, _ := establishedPipe(t)
	open := Stats()
	if d := open.Connects - before.Connects; d != 1 {
		t.Fatalf("Connects moved by %d, want 1", d)
	}
	if d := open.Open() - before.Open(); d != 1 {
		t.Fatalf("Open moved by %d, want 1", d)
	}

	_ = s.closeAs(CloseReaderWait)
	_ = s.closeAs(ClosePoolError)
	_ = s.Close()
	wantOnlyClose(t, &before, CloseReaderWait)
	closed := Stats()
	if d := closed.Open() - before.Open(); d != 0 {
		t.Fatalf("Open ended %d away from where it began", d)
	}
}

// TestFailedDialIsNotAClose: a socket that never finished its handshake
// closes without a count. A failed dial is a DialFailure already.
func TestFailedDialIsNotAClose(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = server.Close() })
	before := Stats()
	s := &autoClosingSocket{conn: client}
	_ = s.closeAs(CloseReadTimeout)
	s.markEstablished() // too late: the socket is closed
	after := Stats()
	if after.Connects != before.Connects || after.Closes != before.Closes {
		t.Fatal("a socket that was never established was counted")
	}
}

// TestSocketErrorsAreSortedByCause: a read that hits its deadline counts
// as a timeout, a read on a connection the server ended counts as closed
// by the server, a failed write counts as a write error.
func TestSocketErrorsAreSortedByCause(t *testing.T) {
	buf := make([]byte, 8)

	before := Stats()
	s, _ := establishedPipe(t)
	soon := time.Now().Add(20 * time.Millisecond)
	if err := s.SetDeadline(soon); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(buf); err == nil {
		t.Fatal("the read outlived its deadline")
	}
	wantOnlyClose(t, &before, CloseReadTimeout)

	before = Stats()
	s, server := establishedPipe(t)
	_ = server.Close()
	if _, err := s.Read(buf); err == nil {
		t.Fatal("the read outlived the server's close")
	}
	wantOnlyClose(t, &before, CloseServerClosed)

	before = Stats()
	s, server = establishedPipe(t)
	_ = server.Close()
	if _, err := s.Write(buf); err == nil {
		t.Fatal("the write outlived the server's close")
	}
	wantOnlyClose(t, &before, CloseWriteError)
}

// endsOnWait is a ctx that is alive when asked for its error and over the
// moment anyone waits on it: a ctx that ends right after acquireReader's
// first check, with no timer for a slow test runner to miss.
type endsOnWait struct {
	context.Context
	waited atomic.Bool
}

func (c *endsOnWait) Done() <-chan struct{} {
	c.waited.Store(true)
	over := make(chan struct{})
	close(over)
	return over
}

func (c *endsOnWait) Err() error {
	if c.waited.Load() {
		return context.Canceled
	}
	return nil
}

// TestReaderRetiresAreCounted: acquireReader gives a connection up in two
// places, and each has its own count.
func TestReaderRetiresAreCounted(t *testing.T) {
	// The reader is out, as while a drain holds it: the next acquirer
	// sends its signal, waits, and its ctx ends first. The ctx is ended
	// only once the signal is out, so the wait is what it interrupts.
	c := establishedIdleConn(t)
	if _, err := c.acquireReader(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := Stats()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waited := make(chan error, 1)
	go func() {
		_, err := c.acquireReader(ctx)
		waited <- err
	}()
	for len(c.acquireReaderSignal) == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-waited; err == nil {
		t.Fatal("acquireReader returned a reader that was not there")
	}
	wantOnlyClose(t, &before, CloseReaderWait)

	// The signal slot is still full from an acquirer nobody answered: the
	// send itself cannot happen, and the ctx ends while it waits.
	c = establishedIdleConn(t)
	if _, err := c.acquireReader(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.acquireReaderSignal <- struct{}{}
	before = Stats()
	late := &endsOnWait{Context: context.Background()}
	if _, err := c.acquireReader(late); err == nil {
		t.Fatal("acquireReader got past a full signal slot")
	}
	wantOnlyClose(t, &before, CloseReaderSignal)
}

// TestPoolCloseKeepsItsReason: a close the pool decides on is counted
// under the pool's reason, also when the graceful close cannot get the
// reader and gives the connection up on the way.
func TestPoolCloseKeepsItsReason(t *testing.T) {
	// A healthy connection: Terminate goes out, then the socket closes.
	before := Stats()
	healthy := pooled(establishedIdleConn(t))
	if err := healthy.closeAs(ClosePoolShutdown); err != nil {
		t.Fatal(err)
	}
	wantOnlyClose(t, &before, ClosePoolShutdown)

	// The reader never comes back, as behind a drain that does not end.
	// Only this half shortens the wait: the healthy close above keeps the
	// full second, so a slow test runner cannot fail it.
	old := closeAcquireTimeout
	closeAcquireTimeout = 50 * time.Millisecond
	t.Cleanup(func() { closeAcquireTimeout = old })
	c := establishedIdleConn(t)
	if _, err := c.acquireReader(context.Background()); err != nil {
		t.Fatal(err)
	}
	before = Stats()
	if err := pooled(c).closeAs(ClosePoolIdle); err == nil {
		t.Fatal("a close that never got the reader returned nil")
	}
	wantOnlyClose(t, &before, ClosePoolIdle)
}

// TestReleaseCountsTheSlotItEmpties: a release with a connection error
// counts the emptied slot under the error's class. A connection that was
// still open is closed under ClosePoolError; one that was dead already is
// not counted a second time.
func TestReleaseCountsTheSlotItEmpties(t *testing.T) {
	p := &Pool{potentialConns: make(chan struct{}, 8)}
	timeout := gelerrint.NewClientConnectionTimeoutError("", nil)
	closed := gelerrint.NewClientConnectionClosedError("", nil)
	failed := gelerrint.NewClientConnectionFailedTemporarilyError("", nil)

	before := Stats()
	for _, err := range []error{timeout, closed, failed} {
		_ = p.Release(pooled(establishedIdleConn(t)), err)
	}
	after := Stats()
	if d := after.ReleaseErrTimeout - before.ReleaseErrTimeout; d != 1 {
		t.Fatalf("ReleaseErrTimeout moved by %d, want 1", d)
	}
	if d := after.ReleaseErrClosed - before.ReleaseErrClosed; d != 1 {
		t.Fatalf("ReleaseErrClosed moved by %d, want 1", d)
	}
	if d := after.ReleaseErrFailed - before.ReleaseErrFailed; d != 1 {
		t.Fatalf("ReleaseErrFailed moved by %d, want 1", d)
	}
	d := after.Closes[ClosePoolError] - before.Closes[ClosePoolError]
	if d != 3 {
		t.Fatalf("ClosePoolError counted %d, want 3", d)
	}
	if len(p.potentialConns) != 3 {
		t.Fatalf("%d slots came back, want 3", len(p.potentialConns))
	}

	dead := establishedIdleConn(t)
	_ = dead.soc.closeAs(CloseReaderWait)
	before = Stats()
	_ = p.Release(pooled(dead), timeout)
	after = Stats()
	if after.Closes != before.Closes {
		t.Fatal("a connection that was dead already was counted twice")
	}
	if d := after.ReleaseErrTimeout - before.ReleaseErrTimeout; d != 1 {
		t.Fatalf("the dead connection's slot moved by %d, want 1", d)
	}
}

// TestIdleTimerAndTrimsAreCounted: the idle timer empties a slot and closes
// its connection under ClosePoolIdle; a release into a full idle list
// closes under ClosePoolTrim, with and without an idle timeout.
func TestIdleTimerAndTrimsAreCounted(t *testing.T) {
	idleAfter := func(c *protocolConnection, d time.Duration) {
		c.SystemConfig.SessionIdleTimeout = types.NewOptionalDuration(
			types.Duration(d.Microseconds()))
	}

	p := &Pool{
		potentialConns: make(chan struct{}, 8),
		freeConns:      make(chan func() *transactableConn, 1),
	}
	c := establishedIdleConn(t)
	idleAfter(c, 20*time.Millisecond)
	before := Stats()
	if err := p.Release(pooled(c), nil); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !c.isClosed() {
		if time.Now().After(deadline) {
			t.Fatal("the idle timer never closed the connection")
		}
		time.Sleep(5 * time.Millisecond)
	}
	wantOnlyClose(t, &before, ClosePoolIdle)
	expired := Stats()
	if d := expired.IdleExpiries - before.IdleExpiries; d != 1 {
		t.Fatalf("IdleExpiries moved by %d, want 1", d)
	}

	// No room in the idle list: the release trims.
	full := &Pool{
		potentialConns: make(chan struct{}, 8),
		freeConns:      make(chan func() *transactableConn),
	}
	before = Stats()
	if err := full.Release(pooled(establishedIdleConn(t)), nil); err != nil {
		t.Fatal(err)
	}
	wantOnlyClose(t, &before, ClosePoolTrim)

	c = establishedIdleConn(t)
	idleAfter(c, 0) // 0 turns the idle timer off: the other trim branch
	before = Stats()
	if err := full.Release(pooled(c), nil); err != nil {
		t.Fatal(err)
	}
	wantOnlyClose(t, &before, ClosePoolTrim)
}

// TestDialsAreSplitByWhoAsked: each dial is counted once more under the one
// who asked for it, the three add up to Dials, and a refused dial is not a
// connection.
func TestDialsAreSplitByWhoAsked(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close() // nobody listens here any more: every dial is refused

	p, err := NewPool(
		"gel://admin@"+addr+"/main?tls_security=insecure",
		gelcfg.Options{
			ConnectTimeout:     time.Second,
			WaitUntilAvailable: time.Millisecond,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	before := Stats()
	if _, err := p.newConn(ctx); err == nil {
		t.Fatal("the pool's dial into a closed port succeeded")
	}
	conn := &reconnectingConn{
		Cfg:             p.Cfg,
		cacheCollection: p.cacheCollection,
	}
	if err := conn.ensureConnection(ctx); err == nil {
		t.Fatal("the dial in place into a closed port succeeded")
	}
	if err := conn.reconnect(ctx, true, dialRetry); err == nil {
		t.Fatal("the retry dial into a closed port succeeded")
	}
	after := Stats()

	grow := after.DialsGrow - before.DialsGrow
	inPlace := after.DialsInPlace - before.DialsInPlace
	retry := after.DialsRetry - before.DialsRetry
	if grow < 1 || inPlace < 1 || retry != 1 {
		t.Fatalf("dials by who asked: pool %d, in place %d, retry %d",
			grow, inPlace, retry)
	}
	if all := after.Dials - before.Dials; grow+inPlace+retry != all {
		t.Fatalf("the split adds up to %d, Dials moved by %d",
			grow+inPlace+retry, all)
	}
	if after.Connects != before.Connects || after.Closes != before.Closes {
		t.Fatal("a refused dial was counted as a connection")
	}
}
