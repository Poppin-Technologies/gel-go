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
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// A connection is opened by a dial: the socket, then the handshake, which
// the client's own code reads. A panic in that code is a dial that never
// returns. Every entry point gives its connection back since With
// (pool_crash_test.go), but a dial runs where there is no connection to
// give back yet, and what it held stayed lost until the process restarted:
// the pool's seat, the dial gate's slot, the lock of the pool's first dial
// and every connection Warm had opened before it. These tests crash a
// played dial on each of those roads. Nothing recovers the panic for the
// caller: it arrives as it was thrown.

// dialCrash is what a crashed dial panics with.
const dialCrash = "crash while the handshake is read"

// endDials makes the dials with these numbers end in end, which never
// returns, the first dial after it being 1. Every other dial goes on to the
// played pool, whose cleanup puts the real dial back.
func endDials(end func(), numbers ...int32) {
	played := connect
	var n atomic.Int32
	connect = func(
		ctx context.Context,
		cfg *connConfig,
		caches cacheCollection,
	) (*protocolConnection, error) {
		if slices.Contains(numbers, n.Add(1)) {
			end()
		}
		return played(ctx, cfg, caches)
	}
}

// crashDials makes the dials with these numbers panic.
func crashDials(numbers ...int32) {
	endDials(func() { panic(dialCrash) }, numbers...)
}

// live is a played server that answers its first statement with one row.
func live(server net.Conn) { play(server, storedAnswer()) }

// seats makes a played pool, built for one connection, a pool of n.
func seats(p *Pool, n int) {
	p.Concurrency = n
	p.freeConns = make(chan func() *transactableConn, n)
}

// wantDialCrash runs call and wants it to end in the dial's panic, as it
// was thrown.
func wantDialCrash(t *testing.T, call func()) {
	t.Helper()
	crash := func() (crash interface{}) {
		defer func() { crash = recover() }()
		call()
		return nil
	}()
	if crash != dialCrash {
		t.Fatalf("the caller got %v, want the crash as it was: %q",
			crash, dialCrash)
	}
}

// wantEverySeat borrows n connections of the pool at once, which only a
// pool that still has all of its n seats can lend, and gives them back. A
// borrow that still waits after its ctx ended waits for a lock.
func wantEverySeat(t *testing.T, p *Pool, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	var (
		lent []*transactableConn
		err  error
		done = make(chan struct{})
	)
	go func() {
		defer close(done)
		for len(lent) < n && err == nil {
			var conn *transactableConn
			if conn, err = p.Acquire(ctx); err == nil {
				lent = append(lent, conn)
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("a borrow still waits two seconds after its ctx ended: " +
			"a lock of the pool was never given back")
	}

	for _, conn := range lent {
		if e := p.Release(conn, nil); e != nil {
			t.Fatal(e)
		}
	}
	if err != nil {
		t.Fatalf("the pool lends %d of its %d connections at once, "+
			"the next borrow got: %v", len(lent), n, err)
	}
}

// TestCrashInThePoolsFirstDialLeavesNoLockBehind: the pool's first dial
// runs under the lock that guards the pool's size. A panic in it left the
// lock held: every later borrow waited on it for good, deaf to its ctx,
// and so did Close.
func TestCrashInThePoolsFirstDialLeavesNoLockBehind(t *testing.T) {
	p, _ := newPlayedPool(t, protocolVersion3p0, live)
	crashDials(1)

	wantDialCrash(t, func() { _, _ = p.Acquire(context.Background()) })

	wantEverySeat(t, p, 1)
	wantNextStatementAnswered(t, p)
}

// TestCrashInADialForOneMoreConnectionCostsNoSeat: every open connection of
// the pool is lent, so the next borrow takes a free seat and dials for it.
// A panic in that dial took the seat with it: a pool of four lent three at
// once from then on, and nothing after four such dials.
func TestCrashInADialForOneMoreConnectionCostsNoSeat(t *testing.T) {
	p, _ := newPlayedPool(t, protocolVersion3p0, live, live)
	seats(p, 2)
	crashDials(2)

	ctx := context.Background()
	lent, err := p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wantDialCrash(t, func() { _, _ = p.Acquire(ctx) })
	if err = p.Release(lent, nil); err != nil {
		t.Fatal(err)
	}

	wantEverySeat(t, p, 2)
	wantNextStatementAnswered(t, p)
}

// TestCrashInADialGivesItsDialSlotBack: a pool dials through a gate that
// lets DialConcurrency dials run at once (dialgate.go). A panic in a dial
// kept its slot of the gate: after that many crashed dials the pool opened
// no connection any more. The gate here has ONE slot. The dial that
// crashes is the one a statement makes in place of a connection that died
// in the pool, so its seat comes back through With and only the slot is at
// stake. A dial that gave no connection is a failed dial in Stats, and it
// says nothing about the server: the gate's backoff stays as it was.
func TestCrashInADialGivesItsDialSlotBack(t *testing.T) {
	p, line := newPlayedPool(t, protocolVersion3p0,
		func(server net.Conn) {
			answerThenHangUp(server, storedAnswer()...)
		},
		live,
	)
	p.dial = newDialGate(1, time.Second)
	crashDials(2)

	wantNextStatementAnswered(t, p)
	// the next statement meets a connection the client has seen die
	waitClosed(t, line(0))
	// the gate stands in a backoff whose window has passed
	backoff, notBefore := 400*time.Millisecond, time.Now().Add(-time.Minute)
	p.dial.mu.Lock()
	p.dial.backoff, p.dial.notBefore = backoff, notBefore
	p.dial.mu.Unlock()
	before := Stats()
	wantDialCrash(t, func() {
		var value string
		_ = poolQuery(t, p, "QuerySingle", &value, nil)
	})

	if taken := len(p.dial.slots); taken != 0 {
		t.Fatalf("%d slot(s) of the dial gate are taken and no dial "+
			"runs: the dial that crashed kept its slot", taken)
	}
	p.dial.mu.Lock()
	gotBackoff, gotNotBefore := p.dial.backoff, p.dial.notBefore
	p.dial.mu.Unlock()
	if gotBackoff != backoff || !gotNotBefore.Equal(notBefore) {
		t.Fatalf("the gate's backoff went from %v to %v (its window "+
			"moved: %v): a dial that crashed says nothing about the "+
			"server", backoff, gotBackoff, !gotNotBefore.Equal(notBefore))
	}
	if failed := Stats().DialFailures - before.DialFailures; failed != 1 {
		t.Fatalf("%d failed dial(s) counted, want 1: the dial that "+
			"crashed gave no connection", failed)
	}
	wantNextStatementAnswered(t, p)
}

// TestCrashInADialOfWarmCostsNoConnection: Warm holds every connection it
// has opened until the pool is full. A panic in one of its dials left them
// all in its hand, open and lent for good, beside the seat of the dial
// that crashed: the pool lent nothing from then on. A caller that warms a
// pool at rest and recovers the panic, as a refill loop does, lost the
// whole pool to one crashed dial.
func TestCrashInADialOfWarmCostsNoConnection(t *testing.T) {
	p, _ := newPlayedPool(t, protocolVersion3p0, live, live, live, live)
	seats(p, 4)
	crashDials(4)

	wantDialCrash(t, func() { _, _ = p.Warm(context.Background()) })

	// Three connections are open and a dial past the four played ones
	// fails, so all four are lent only when Warm gave its three back.
	wantEverySeat(t, p, 4)
	wantNextStatementAnswered(t, p)
}

// TestGoexitInADialGivesBackWhatItHeld: a dial can also end without a
// panic and without returning. runtime.Goexit ends its goroutine and runs
// the deferred calls, as a panic does, so the seat and the slot of the dial
// gate come back the same way. The gate has ONE slot: the borrow that
// follows needs both.
func TestGoexitInADialGivesBackWhatItHeld(t *testing.T) {
	p, _ := newPlayedPool(t, protocolVersion3p0, live, live)
	seats(p, 2)
	p.dial = newDialGate(1, 0)
	endDials(runtime.Goexit, 2)

	ctx := context.Background()
	lent, err := p.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// the dial gets a goroutine of its own: a Goexit ends it
	returned, ended := false, make(chan struct{})
	go func() {
		defer close(ended)
		_, _ = p.Acquire(ctx)
		returned = true
	}()
	<-ended
	if returned {
		t.Fatal("the borrow returned, want its dial to end the goroutine")
	}
	if err = p.Release(lent, nil); err != nil {
		t.Fatal(err)
	}

	wantEverySeat(t, p, 2)
	wantNextStatementAnswered(t, p)
}
