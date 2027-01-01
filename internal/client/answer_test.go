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
	"encoding/binary"
	"errors"
	"net"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/geldata/gel-go/gelcfg"
	"github.com/geldata/gel-go/gelerr"
	"github.com/geldata/gel-go/internal"
	"github.com/geldata/gel-go/internal/cache"
	"github.com/geldata/gel-go/internal/codecs"
	"github.com/geldata/gel-go/internal/descriptor"
)

// playedVersions: 3.0 is what a Gel 6 or 7 server speaks (execute2pX), 1.0
// is the older flow with the same reading loop (execute1pX).
var playedVersions = []struct {
	name    string
	version internal.ProtocolVersion
}{
	{"protocol 3.0", protocolVersion3p0},
	{"protocol 1.0", internal.ProtocolVersion{Major: 1, Minor: 0}},
}

const playedCmd = "insert Seat { holder := <str>$0 } unless conflict"

// rowMsg is a Data message with one str.
func rowMsg(s string) []byte {
	b := []byte{0, 1}
	b = binary.BigEndian.AppendUint32(b, uint32(len(s)))
	return frame(Data, append(b, s...))
}

// conflictMsg is the ErrorResponse a colliding write gets at its commit:
// TransactionSerializationError, which asks the client for another try.
func conflictMsg() []byte {
	msg := "could not serialize access due to concurrent update"
	b := []byte{0x78} // severity: error
	b = binary.BigEndian.AppendUint32(b, 0x05_03_01_01)
	b = binary.BigEndian.AppendUint32(b, uint32(len(msg)))
	b = append(b, msg...)
	return frame(ErrorResponse, append(b, 0, 0)) // no attributes
}

// completeMsg is a CommandComplete: no annotations, the capabilities of a
// write, a status and no state.
func completeMsg() []byte {
	b := []byte{0, 0}
	b = binary.BigEndian.AppendUint64(b, capabilitiesModifications)
	b = binary.BigEndian.AppendUint32(b, 6)
	b = append(b, "INSERT"...)
	b = append(b, make([]byte, 16+4)...) // zero state id, empty state
	return frame(CommandComplete, b)
}

// newPlayedConn is a pooled connection over an in-memory pipe whose other
// end, returned, stands in for Gel.
func newPlayedConn(
	t *testing.T,
	version internal.ProtocolVersion,
) (*transactableConn, net.Conn) {
	t.Helper()
	pc, server, r := newDrainablePipeConn(t)
	pc.protocolVersion = version
	pc.stateCodec = codecs.NoOpEncoder
	pc.cacheCollection = cacheCollection{
		typeIDCache:       cache.New(10),
		inCodecCache:      cache.New(10),
		outCodecCache:     cache.New(10),
		capabilitiesCache: cache.New(10),
	}
	if err := pc.releaseReader(r); err != nil {
		t.Fatal(err)
	}

	return &transactableConn{reconnectingConn: &reconnectingConn{
		borrowableConn:  borrowableConn{conn: pc},
		cacheCollection: pc.cacheCollection,
	}}, server
}

// play answers the n-th statement the client sends with replies[n] and
// reports how many statements it was sent. A statement past the script gets
// no answer, so the client's ctx ends the test.
func play(server net.Conn, replies ...[][]byte) (asked func() int) {
	var n atomic.Int32
	go func() {
		// one Read takes a whole statement: the client writes it at once
		// and the pipe does not buffer
		buf := make([]byte, 64*1024)
		for {
			if _, err := server.Read(buf); err != nil {
				return
			}
			i := int(n.Add(1)) - 1
			if i >= len(replies) {
				continue
			}
			for _, m := range replies[i] {
				if _, err := server.Write(m); err != nil {
					return
				}
			}
		}
	}()

	return func() int { return int(n.Load()) }
}

// runPlayed runs playedCmd through RunQuery on a connection that knows the
// statement the way a first run leaves it: no arguments to encode, a str
// (bytes for a []byte out) for every row, and a write, so only a conflict
// is tried again.
func runPlayed(
	t *testing.T,
	c *transactableConn,
	method string,
	out interface{},
	attempts int,
) error {
	t.Helper()
	cfg := primePlayed(t, c.cacheCollection, method, out, attempts, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return RunQuery(ctx, c, method, playedCmd, out, nil, nil, cfg, false)
}

// primePlayed makes the caches know playedCmd (see runPlayed) and returns
// the config to run it with. A decoder that is not nil reads the rows.
func primePlayed(
	t *testing.T,
	caches cacheCollection,
	method string,
	out interface{},
	attempts int,
	decoder codecs.Decoder,
) *QueryConfig {
	t.Helper()
	rule := gelcfg.NewRetryRule().
		WithAttempts(attempts).
		WithBackoff(func(int) time.Duration { return time.Millisecond })
	cfg := &QueryConfig{
		RetryOptions: gelcfg.NewRetryOptions().WithDefault(rule),
	}

	// the probe gets an out of its own: NewQuery empties a slice
	probeOut := reflect.New(reflect.TypeOf(out).Elem()).Interface()
	probe, err := NewQuery(
		method, playedCmd, nil, userCapabilities, nil, probeOut, true,
		cfg, false,
	)
	if err != nil {
		t.Fatal(err)
	}
	if decoder == nil {
		decoder = &codecs.StrCodec{ID: codecs.StrID}
		if _, ok := out.(*[]byte); ok {
			decoder = &codecs.BytesCodec{ID: codecs.BytesID}
		}
	}
	key := makeKey(probe)
	caches.typeIDCache.Put(
		key, idPair{in: descriptor.IDZero, out: decoder.DescriptorID()},
	)
	caches.inCodecCache.Put(descriptor.IDZero, codecs.NoOpEncoder)
	caches.outCodecCache.Put(
		codecKey{ID: decoder.DescriptorID(), Type: probe.outType},
		decoder,
	)
	caches.capabilitiesCache.Put(key, capabilitiesModifications)

	return cfg
}

// TestRetriedStatementHandsBackItsLastTryOnly: the server answers a row,
// then the conflict that asks for another try, and on the second try the
// row it stored. The caller reads ONE row, the stored one. It used to read
// two, the refused try's row first.
func TestRetriedStatementHandsBackItsLastTryOnly(t *testing.T) {
	for _, p := range playedVersions {
		t.Run(p.name, func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			asked := play(server,
				[][]byte{rowMsg("refused"), conflictMsg(), drainTestReady},
				[][]byte{rowMsg("stored"), completeMsg(), drainTestReady},
			)

			var rows []string
			if err := runPlayed(t, c, "Query", &rows, 3); err != nil {
				t.Fatal(err)
			}
			if asked() != 2 {
				t.Fatalf("the statement was sent %d times, want 2", asked())
			}
			if len(rows) != 1 || rows[0] != "stored" {
				t.Fatalf("read %q, want only the stored row", rows)
			}
		})
	}
}

// TestRetriedSingleValueIsPutBackBeforeTheNextTry: a QuerySingle whose first
// try read a row that was refused and whose second try answers no row. The
// value used to keep the refused row behind the NoDataError.
func TestRetriedSingleValueIsPutBackBeforeTheNextTry(t *testing.T) {
	for _, p := range playedVersions {
		t.Run(p.name, func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			asked := play(server,
				[][]byte{rowMsg("refused"), conflictMsg(), drainTestReady},
				[][]byte{completeMsg(), drainTestReady},
			)

			value := "handed in"
			err := runPlayed(t, c, "QuerySingle", &value, 3)

			var gelErr gelerr.Error
			if !errors.As(err, &gelErr) ||
				!gelErr.Category(gelerr.NoDataError) {
				t.Fatalf("got %v, want a NoDataError", err)
			}
			if asked() != 2 {
				t.Fatalf("the statement was sent %d times, want 2", asked())
			}
			if value != "handed in" {
				t.Fatalf("the value reads %q, want it as handed in", value)
			}
		})
	}
}

// TestRetriedSingleValueReadsItsLastTry: the second try answers a row.
func TestRetriedSingleValueReadsItsLastTry(t *testing.T) {
	c, server := newPlayedConn(t, protocolVersion3p0)
	play(server,
		[][]byte{rowMsg("refused"), conflictMsg(), drainTestReady},
		[][]byte{rowMsg("stored"), completeMsg(), drainTestReady},
	)

	value := "handed in"
	if err := runPlayed(t, c, "QuerySingle", &value, 3); err != nil {
		t.Fatal(err)
	}
	if value != "stored" {
		t.Fatalf("the value reads %q, want the stored row", value)
	}
}

// TestCallThatEndsInAnErrorHandsBackNothing: every try is refused. The
// caller gets the conflict and no row: each one was rolled back. It used to
// get the error with both refused rows in the slice, and the refused row in
// a single value.
func TestCallThatEndsInAnErrorHandsBackNothing(t *testing.T) {
	refusedTwice := func() [][][]byte {
		return [][][]byte{
			{rowMsg("refused 1"), conflictMsg(), drainTestReady},
			{rowMsg("refused 2"), conflictMsg(), drainTestReady},
		}
	}
	wantConflict := func(t *testing.T, err error) {
		t.Helper()
		var gelErr gelerr.Error
		if !errors.As(err, &gelErr) ||
			!gelErr.Category(gelerr.TransactionSerializationError) {
			t.Fatalf("got %v, want the conflict", err)
		}
	}

	for _, p := range playedVersions {
		t.Run(p.name+" rows", func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			asked := play(server, refusedTwice()...)

			var rows []string
			wantConflict(t, runPlayed(t, c, "Query", &rows, 2))
			if asked() != 2 {
				t.Fatalf("the statement was sent %d times, want 2", asked())
			}
			if rows != nil {
				t.Fatalf("read %#v behind an error, want nil as handed in",
					rows)
			}
		})

		t.Run(p.name+" single value", func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			play(server, refusedTwice()...)

			value := "handed in"
			wantConflict(t, runPlayed(t, c, "QuerySingle", &value, 2))
			if value != "handed in" {
				t.Fatalf("the value reads %q, want it as handed in", value)
			}
		})
	}
}

// TestAnswerKeepsTheCallersSliceAsItIs: a statement that answers no row
// leaves a nil slice nil and an empty one empty (a caller that renders the
// slice as JSON tells null from []), and rows already in the slice are gone
// as before.
func TestAnswerKeepsTheCallersSliceAsItIs(t *testing.T) {
	for name, handed := range map[string][]string{
		"nil":    nil,
		"empty":  {},
		"filled": {"left over"},
	} {
		t.Run(name, func(t *testing.T) {
			c, server := newPlayedConn(t, protocolVersion3p0)
			play(server, [][]byte{completeMsg(), drainTestReady})

			rows := handed
			if err := runPlayed(t, c, "Query", &rows, 3); err != nil {
				t.Fatal(err)
			}
			if len(rows) != 0 || (rows == nil) != (handed == nil) {
				t.Fatalf("handed in %#v, got back %#v", handed, rows)
			}
		})
	}
}

// TestRefusedTryNeverWritesTheCallersBytes: a single value that is a filled
// slice. A decoder writes into an array that is large enough, so a refused
// try used to leave its bytes in the caller's array, where the value put
// back read them and an argument of the next try could be them.
func TestRefusedTryNeverWritesTheCallersBytes(t *testing.T) {
	c, server := newPlayedConn(t, protocolVersion3p0)
	play(server,
		[][]byte{rowMsg("refused"), conflictMsg(), drainTestReady},
		[][]byte{completeMsg(), drainTestReady},
	)

	array := []byte("handed in, with room")
	value := array[:9]
	err := runPlayed(t, c, "QuerySingle", &value, 3)

	var gelErr gelerr.Error
	if !errors.As(err, &gelErr) || !gelErr.Category(gelerr.NoDataError) {
		t.Fatalf("got %v, want a NoDataError", err)
	}
	if string(value) != "handed in" ||
		string(array) != "handed in, with room" {
		t.Fatalf("the value reads %q in the array %q", value, array)
	}
}

// TestStoredBytesAreTheLastTrysOwn: the same value when the second try
// answers a row.
func TestStoredBytesAreTheLastTrysOwn(t *testing.T) {
	c, server := newPlayedConn(t, protocolVersion3p0)
	play(server,
		[][]byte{rowMsg("refused"), conflictMsg(), drainTestReady},
		[][]byte{rowMsg("stored"), completeMsg(), drainTestReady},
	)

	array := []byte("handed in, with room")
	value := array[:9]
	if err := runPlayed(t, c, "QuerySingle", &value, 3); err != nil {
		t.Fatal(err)
	}
	if string(value) != "stored" || string(array) != "handed in, with room" {
		t.Fatalf("the value reads %q in the array %q", value, array)
	}
}

// TestDroppedRowsOfANilSliceAreNil: rows a good answer stored are dropped
// when the statement is asked again (a read whose connection broke after
// the answer). A slice handed in nil is nil again, an empty one empty.
func TestDroppedRowsOfANilSliceAreNil(t *testing.T) {
	for name, handed := range map[string][]string{"nil": nil, "empty": {}} {
		t.Run(name, func(t *testing.T) {
			rows := handed
			q, err := NewQuery(
				"Query", playedCmd, nil, 0, nil, &rows, true, &QueryConfig{},
				false,
			)
			if err != nil {
				t.Fatal(err)
			}

			rows = append(rows, "stored by a try")
			q.dropAnswer()
			if len(rows) != 0 || (rows == nil) != (handed == nil) {
				t.Fatalf("handed in %#v, got back %#v", handed, rows)
			}
		})
	}
}

// BenchmarkKeepHandedIn prices the copy a single value costs once per query
// that answers a row.
func BenchmarkKeepHandedIn(b *testing.B) {
	type row struct {
		ID     [16]byte
		Name   string
		Title  string
		Counts [8]int64
		Tags   []string
	}
	var out row
	q, err := NewQuery(
		"QuerySingle", playedCmd, nil, 0, nil, &out, true, &QueryConfig{},
		false,
	)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		q.handedIn = reflect.Value{}
		q.keepHandedIn()
	}
}
