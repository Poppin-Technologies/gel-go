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
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/geldata/gel-go/gelcfg"
	"github.com/geldata/gel-go/gelerr"
	types "github.com/geldata/gel-go/geltypes"
	"github.com/geldata/gel-go/internal/codecs"
	"github.com/geldata/gel-go/internal/descriptor"
)

// answerEachThenHangUp answers one statement after the other and closes the
// line right behind the last answer.
func answerEachThenHangUp(server net.Conn, answers ...[][]byte) {
	go func() {
		buf := make([]byte, 64*1024)
		for _, answer := range answers {
			if _, err := server.Read(buf); err != nil {
				return
			}
			for _, m := range answer {
				if _, err := server.Write(m); err != nil {
					return
				}
			}
		}
		_ = server.Close()
	}()
}

// primeNoRows makes the caches know q as a write that answers no rows.
func primeNoRows(caches cacheCollection, q *query) {
	key := makeKey(q)
	caches.typeIDCache.Put(
		key, idPair{in: descriptor.IDZero, out: descriptor.IDZero},
	)
	caches.inCodecCache.Put(descriptor.IDZero, codecs.NoOpEncoder)
	caches.outCodecCache.Put(
		codecKey{ID: descriptor.IDZero, Type: q.outType},
		codecs.NoOpDecoder,
	)
	caches.capabilitiesCache.Put(key, capabilitiesModifications)
}

// executePlayed runs playedCmd the way Execute does: a write that reads no
// rows back.
func executePlayed(t *testing.T, c *transactableConn) error {
	t.Helper()
	cfg := &QueryConfig{RetryOptions: gelcfg.NewRetryOptions()}
	q, err := NewQuery(
		"Execute", playedCmd, nil, userCapabilities, nil, nil, true, cfg,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	primeNoRows(c.cacheCollection, q)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.ScriptFlow(ctx, q)
}

// commitPlayed runs a transaction with an empty block: START TRANSACTION,
// then COMMIT.
func commitPlayed(t *testing.T, c *transactableConn) error {
	t.Helper()
	cfg := &QueryConfig{
		TxOptions:    gelcfg.NewTxOptions(),
		RetryOptions: gelcfg.NewRetryOptions(),
	}
	start, err := startTxQuery(cfg.TxOptions, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, cmd := range []string{start, "COMMIT;"} {
		q, err := NewQuery(
			"Execute", cmd, nil, txCapabilities, nil, nil, false, cfg, true,
		)
		if err != nil {
			t.Fatal(err)
		}
		primeNoRows(c.cacheCollection, q)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	block := func(context.Context, types.Tx) error { return nil }
	return c.Tx(ctx, block, nil, cfg)
}

// TestCompleteAnswerStandsWhenTheLineDropsBehindIt: the server answers a
// write in full, ReadyForCommand included, and the connection is gone right
// behind the answer (a restart or a failover of the database). The answer
// stands: the database stored the write, and a write is not asked again.
//
// The flows used to end in FirstError(err, releaseReader(r)), and handing
// the reader back answers a connection error once the hang-up was seen. So
// a write the database had stored came back as failed, and a commit as not
// committed. Whether the hang-up is seen first is a race: 200 rounds.
func TestCompleteAnswerStandsWhenTheLineDropsBehindIt(t *testing.T) {
	const rounds = 200
	noRows := [][]byte{completeMsg(), drainTestReady}

	for _, p := range playedVersions {
		t.Run(p.name+" rows as a list", func(t *testing.T) {
			for round := 1; round <= rounds; round++ {
				c, server := newPlayedConn(t, p.version)
				answerThenHangUp(server, storedAnswer()...)

				rows := []string{"handed in"}
				err := runPlayed(t, c, "Query", &rows, 3)
				if err != nil || len(rows) != 1 || rows[0] != "stored" {
					t.Fatalf("round %d: got %v and the rows %q, want the "+
						"stored row and no error", round, err, rows)
				}
			}
		})

		t.Run(p.name+" a single row", func(t *testing.T) {
			for round := 1; round <= rounds; round++ {
				c, server := newPlayedConn(t, p.version)
				answerThenHangUp(server, storedAnswer()...)

				value := "handed in"
				err := runPlayed(t, c, "QuerySingle", &value, 3)
				if err != nil || value != "stored" {
					t.Fatalf("round %d: got %v and the value %q, want the "+
						"stored row and no error", round, err, value)
				}
			}
		})

		t.Run(p.name+" no rows", func(t *testing.T) {
			for round := 1; round <= rounds; round++ {
				c, server := newPlayedConn(t, p.version)
				answerThenHangUp(server, noRows...)

				if err := executePlayed(t, c); err != nil {
					t.Fatalf("round %d: got %v, want no error for a "+
						"write that was stored", round, err)
				}
			}
		})

		t.Run(p.name+" the commit of a Tx", func(t *testing.T) {
			for round := 1; round <= rounds; round++ {
				c, server := newPlayedConn(t, p.version)
				answerEachThenHangUp(server, noRows, noRows)

				if err := commitPlayed(t, c); err != nil {
					t.Fatalf("round %d: got %v, want no error for a "+
						"transaction that was committed", round, err)
				}
			}
		})
	}
}

// TestAnswerCutBeforeItsEndIsAnError: the row and CommandComplete arrive and
// the connection is gone before ReadyForCommand. That answer did not arrive
// whole and is never called stored: the caller gets the connection's error
// and its value as it was handed in.
func TestAnswerCutBeforeItsEndIsAnError(t *testing.T) {
	cut := [][]byte{rowMsg("stored"), completeMsg()}
	wantLineDropped := func(t *testing.T, err error) {
		t.Helper()
		var gelErr gelerr.Error
		if !errors.As(err, &gelErr) ||
			!gelErr.Category(gelerr.ClientConnectionError) {
			t.Fatalf("got %v, want the connection's error", err)
		}
	}

	for _, p := range playedVersions {
		t.Run(p.name+" rows as a list", func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			answerThenHangUp(server, cut...)

			rows := []string{"handed in"}
			wantLineDropped(t, runPlayed(t, c, "Query", &rows, 3))
			if len(rows) != 0 {
				t.Fatalf("the rows read %q, want none", rows)
			}
		})

		t.Run(p.name+" a single row", func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			answerThenHangUp(server, cut...)

			value := "handed in"
			wantLineDropped(t, runPlayed(t, c, "QuerySingle", &value, 3))
			if value != "handed in" {
				t.Fatalf("the value reads %q, want it as handed in", value)
			}
		})

		t.Run(p.name+" no rows", func(t *testing.T) {
			c, server := newPlayedConn(t, p.version)
			answerThenHangUp(server, completeMsg())

			wantLineDropped(t, executePlayed(t, c))
		})
	}
}

// TestConnectionThatDroppedBehindACompleteAnswerLeavesThePool: the answer
// stands and its dead connection goes back to the pool like any other. The
// next statement on the same pool finds it dead, dials anew and is answered.
// The pool holds ONE connection, so a dead one that stayed would show.
func TestConnectionThatDroppedBehindACompleteAnswerLeavesThePool(
	t *testing.T,
) {
	for round := 1; round <= 20; round++ {
		p, line := newPlayedPool(t, protocolVersion3p0,
			func(server net.Conn) {
				answerThenHangUp(server, storedAnswer()...)
			},
			func(server net.Conn) { play(server, storedAnswer()) },
		)

		var value string
		err := poolQuery(t, p, "QuerySingle", &value, nil)
		if err != nil || value != "stored" {
			t.Fatalf("round %d: got %v and the value %q, want the stored "+
				"row and no error", round, err, value)
		}

		// the next statement meets a connection the client has seen die
		waitClosed(t, line(0))
		wantNextStatementAnswered(t, p)
	}
}

// waitClosed waits until the client has seen that c's server hung up.
func waitClosed(t *testing.T, c *protocolConnection) {
	t.Helper()
	for wait := 0; !c.isClosed(); wait++ {
		if wait == 1000 {
			t.Fatal("the hang-up was never seen")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestTxBlockRunsAgainWhenItsConnectionDroppedBehindItsLastAnswer: the
// connection of a transaction is gone right behind the answer of the
// block's last statement. That answer stands, the block returns without an
// error, and the database has dropped the transaction with the connection.
// COMMIT is not sent into the dead connection: the block runs again on a
// new one, as it does for a connection error inside the block, and commits
// there. The caller used to get the connection's error from the statement
// in most rounds, which ran the block again; with the answer standing and
// no look at the connection before COMMIT, every such transaction would
// end in the commit's connection error.
func TestTxBlockRunsAgainWhenItsConnectionDroppedBehindItsLastAnswer(
	t *testing.T,
) {
	noRows := [][]byte{completeMsg(), drainTestReady}
	p, line := newPlayedPool(t, protocolVersion3p0,
		func(server net.Conn) {
			// START TRANSACTION and the block's write, then the hang-up
			answerEachThenHangUp(server, noRows, storedAnswer())
		},
		func(server net.Conn) {
			// START TRANSACTION, the block's write and COMMIT
			play(server, noRows, storedAnswer(), noRows)
		},
	)
	var value string
	cfg := primePlayed(t, p.cacheCollection, "QuerySingle", &value, 3, nil)
	cfg.TxOptions = gelcfg.NewTxOptions()

	runs := 0
	block := func(ctx context.Context, tx types.Tx) error {
		runs++
		if err := tx.QuerySingle(ctx, playedCmd, &value); err != nil {
			return err
		}
		if runs == 1 {
			// COMMIT meets a connection the client has seen die
			waitClosed(t, line(0))
		}
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := p.With(ctx, func(conn *PoolConn) error {
		return conn.Tx(ctx, block, nil, cfg)
	})
	if err != nil || runs != 2 || value != "stored" {
		t.Fatalf("got %v after %d runs of the block and the value %q, "+
			"want the transaction committed on its second run",
			err, runs, value)
	}
}

// goodbyeMsg is an ErrorResponse a server sends on its own before it closes
// a connection: AvailabilityError, "the server is going away".
func goodbyeMsg() []byte {
	msg := "the server is going away"
	b := []byte{0x78} // severity: error
	b = binary.BigEndian.AppendUint32(b, 0x08_00_00_00)
	b = binary.BigEndian.AppendUint32(b, uint32(len(msg)))
	b = append(b, msg...)
	return frame(ErrorResponse, append(b, 0, 0)) // no attributes
}

// TestErrorMessageBehindACompleteAnswerIsNotTheStatements: the server ends
// the answer with ReadyForCommand, then says why it hangs up and does so, as
// a database that shuts down can. That message belongs to no statement: the
// answer stands and the write is stored.
//
// The reading loops went on behind ReadyForCommand. A message in the same
// read was always taken for the statement's own, one in the next read
// whenever the reader picked it over "done": the stored write came back as
// that error.
func TestErrorMessageBehindACompleteAnswerIsNotTheStatements(t *testing.T) {
	stored := bytes.Join(storedAnswer(), nil)
	behind := []struct {
		name   string
		answer [][]byte
	}{
		{"in the same read", [][]byte{
			append(append([]byte{}, stored...), goodbyeMsg()...),
		}},
		{"in the next read", [][]byte{stored, goodbyeMsg()}},
	}

	for _, p := range playedVersions {
		for _, b := range behind {
			t.Run(p.name+" "+b.name, func(t *testing.T) {
				for round := 1; round <= 100; round++ {
					c, server := newPlayedConn(t, p.version)
					answerThenHangUp(server, b.answer...)

					value := "handed in"
					err := runPlayed(t, c, "QuerySingle", &value, 3)
					if err != nil || value != "stored" {
						t.Fatalf("round %d: got %v and the value %q, "+
							"want the stored row and no error",
							round, err, value)
					}
				}
			})
		}
	}
}
