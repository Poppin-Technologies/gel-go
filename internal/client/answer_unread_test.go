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
	"encoding/binary"
	"errors"
	"net"
	"testing"

	"github.com/geldata/gel-go/gelerr"
	"github.com/geldata/gel-go/geltypes"
	"github.com/geldata/gel-go/internal"
	"github.com/geldata/gel-go/internal/codecs"
	"github.com/geldata/gel-go/internal/descriptor"
)

// hangUp takes one statement and closes the line without an answer: the
// database went away between the statement and its first row (a restart, a
// failover, a network box that cut the line).
func hangUp(server net.Conn) {
	go func() {
		buf := make([]byte, 64*1024)
		if _, err := server.Read(buf); err == nil {
			_ = server.Close()
		}
	}()
}

// TestDroppedLineIsNotNoRow: a single value whose connection is gone before
// its first row. The caller gets the connection's error, the one a read is
// asked again for. It used to get "no row": ErrZeroResults stood in front of
// the connection's error, so a plain value read as a NoDataError and an
// optional value came back unset with no error at all.
func TestDroppedLineIsNotNoRow(t *testing.T) {
	wantLineDropped := func(t *testing.T, err error) {
		t.Helper()
		var gelErr gelerr.Error
		if !errors.As(err, &gelErr) {
			t.Fatalf("got %v, want the connection's error", err)
		}
		if gelErr.Category(gelerr.NoDataError) {
			t.Fatalf("a dropped line reads as no row: %v", err)
		}
		if !gelErr.Category(gelerr.ClientConnectionError) ||
			!gelErr.HasTag(gelerr.ShouldRetry) {
			t.Fatalf("got %v, want a connection error to try again", err)
		}
	}

	for _, p := range playedVersions {
		t.Run(p.name+" plain value", func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			hangUp(server)

			value := "handed in"
			wantLineDropped(t, runPlayed(t, c, "QuerySingle", &value, 3))
			if value != "handed in" {
				t.Fatalf("the value reads %q, want it as handed in", value)
			}
		})

		t.Run(p.name+" optional value", func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			hangUp(server)

			value := geltypes.NewOptionalStr("handed in")
			wantLineDropped(t, runPlayed(t, c, "QuerySingle", &value, 3))
			if v, ok := value.Get(); !ok || v != "handed in" {
				t.Fatalf("the value reads %q (set: %v), want it as handed in",
					v, ok)
			}
		})
	}
}

// answerThenHangUp answers one statement in full and closes the line right
// behind the answer.
func answerThenHangUp(server net.Conn, answer ...[]byte) {
	go func() {
		buf := make([]byte, 64*1024)
		if _, err := server.Read(buf); err != nil {
			return
		}
		for _, m := range answer {
			if _, err := server.Write(m); err != nil {
				return
			}
		}
		_ = server.Close()
	}()
}

// TestCompleteNoRowAnswerStandsWhenTheLineDropsBehindIt: the server answers
// "no row" in full, ReadyForCommand included, and the connection is gone
// right behind it. The answer stands, a NoDataError: the statement is a
// write here, and a write whose answer is known must not be told to try
// again. The reader picks at random between "done" and the hang-up that has
// arrived, so one round proves nothing: with the connection's error winning
// that pick, about 4 rounds in 10 came back as a connection error.
func TestCompleteNoRowAnswerStandsWhenTheLineDropsBehindIt(t *testing.T) {
	for _, p := range playedVersions {
		t.Run(p.name, func(t *testing.T) {
			for round := 1; round <= 200; round++ {
				c, server := newPlayedConn(t, p.version)
				answerThenHangUp(server, completeMsg(), drainTestReady)

				value := "handed in"
				err := runPlayed(t, c, "QuerySingle", &value, 3)

				var gelErr gelerr.Error
				if !errors.As(err, &gelErr) ||
					!gelErr.Category(gelerr.NoDataError) {
					t.Fatalf("round %d: got %v, want the NoDataError of "+
						"the complete answer", round, err)
				}
			}
		})
	}
}

// describedAnewMsg is the CommandDataDescription a server puts in front of
// its rows when the statement's layout is not the one the client sent the
// ids of, as after a migration: no arguments and an int64 for every row.
// args and rows are the ids the message names for the two layouts. Any
// other id than zero for the arguments or the int64's for the rows makes a
// message that cannot be read; the arguments' id is found wrong with the
// rest of the message still unread.
func describedAnewMsg(
	version internal.ProtocolVersion,
	args, rows geltypes.UUID,
) []byte {
	var out []byte
	if version.GTE(protocolVersion2p0) {
		d := append([]byte{byte(descriptor.Scalar)}, codecs.Int64ID[:]...)
		d = binary.BigEndian.AppendUint32(d, uint32(len("std::int64")))
		d = append(d, "std::int64"...)
		d = append(d, 0, 0, 0) // not schema defined, no ancestors
		out = binary.BigEndian.AppendUint32(nil, uint32(len(d)))
		out = append(out, d...)
	} else {
		out = append([]byte{byte(descriptor.BaseScalar)}, codecs.Int64ID[:]...)
	}

	b := []byte{0, 0} // no annotations
	b = binary.BigEndian.AppendUint64(b, capabilitiesModifications)
	b = append(b, byte(AtMostOne))
	b = append(b, args[:]...)
	b = append(b, 0, 0, 0, 0) // no arguments: an empty description
	b = append(b, rows[:]...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(out)))
	return frame(CommandDataDescription, append(b, out...))
}

// int64RowMsg is a Data message with one int64.
func int64RowMsg(n uint64) []byte {
	b := []byte{0, 1, 0, 0, 0, 8}
	return frame(Data, binary.BigEndian.AppendUint64(b, n))
}

// unpanicked runs a call that used to panic. The panic is the test's
// failure, and the test goes on to show what became of the connection.
func unpanicked(t *testing.T, run func() error) (err error) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("the call panicked: %v", p)
			err = errors.New("panicked")
		}
	}()

	return run()
}

// TestNewLayoutThatCannotBeReadIntoTheValueIsAnError: the rows of a
// statement changed their type in the database while this process still
// reads them into a string (a migration under running code), so the server
// describes the answer anew and sends its rows. The caller gets an error
// that is not "no row", and the connection answers the next statement. The
// same when the description itself cannot be read.
//
// It used to panic. There were no decoders for the new layout and the first
// row was decoded through the nil pointer (a description that could not be
// read was itself the nil pointer). The panic left RunQuery with the
// connection's reader never handed back, so the pool lost the connection.
func TestNewLayoutThatCannotBeReadIntoTheValueIsAnError(t *testing.T) {
	layouts := []struct {
		name       string
		args, rows geltypes.UUID
		want       gelerr.ErrorCategory
	}{
		{"does not fit the value", descriptor.IDZero, codecs.Int64ID,
			gelerr.InvalidArgumentError},
		{"rows cannot be read", descriptor.IDZero, codecs.StrID,
			gelerr.ClientError},
		{"arguments cannot be read", codecs.StrID, codecs.Int64ID,
			gelerr.ClientError},
	}

	for _, p := range playedVersions {
		for _, l := range layouts {
			for _, method := range []string{"Query", "QuerySingle"} {
				name := p.name + ", " + l.name + ", " + method
				t.Run(name, func(t *testing.T) {
					c, server := newPlayedConn(t, p.version)
					play(server,
						[][]byte{
							describedAnewMsg(p.version, l.args, l.rows),
							int64RowMsg(7), completeMsg(), drainTestReady,
						},
						[][]byte{
							rowMsg("fits"), completeMsg(), drainTestReady,
						},
					)

					err := unpanicked(t, func() error {
						if method == "Query" {
							var rows []string
							return runPlayed(t, c, method, &rows, 3)
						}
						var value string
						return runPlayed(t, c, method, &value, 3)
					})

					// a NoDataError is a ClientError too: named apart
					var gelErr gelerr.Error
					if !errors.As(err, &gelErr) || !gelErr.Category(l.want) ||
						gelErr.Category(gelerr.NoDataError) {
						t.Errorf("got %v, want a %v that is not \"no row\"",
							err, l.want)
					}

					var next []string
					if err := runPlayed(t, c, "Query", &next, 3); err != nil {
						t.Fatalf("the connection is lost for the next "+
							"statement: %v", err)
					}
					if len(next) != 1 || next[0] != "fits" {
						t.Fatalf("the next statement read %q", next)
					}
				})
			}
		}
	}
}
