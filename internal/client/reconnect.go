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
	"errors"
	"time"

	"github.com/geldata/gel-go/gelerr"
	gelerrint "github.com/geldata/gel-go/internal/gelerr"
)

type reconnectingConn struct {
	borrowableConn
	cacheCollection
	Cfg *connConfig

	// dial is the pool's dial gate (nil: unlimited), see dialgate.go.
	dial *dialGate

	// isClosed is true when the connection has been closed by a user.
	isClosed bool
}

// connect dials one connection. It is a variable so that a test can hand a
// pool connections whose other end it plays (played_pool_test.go).
var connect = connectWithTimeout

// reconnect establishes a new connection with the server retrying the
// connection on failure. Calling reconnect() on a closed connection is an
// error. why says who asked, for the split of Dials in Stats().
func (c *reconnectingConn) reconnect(
	ctx context.Context,
	single bool,
	why dialReason,
) error {
	if c.isClosed {
		return gelerrint.NewInterfaceError("Connection is closed", nil)
	}

	maxTime := time.Now().Add(c.Cfg.waitUntilAvailable)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(maxTime) {
		maxTime = deadline
	}

	var edbErr gelerr.Error
	for {
		if err := c.dial.acquire(ctx); err != nil {
			statDialFailures.Add(1)
			return err
		}
		statDials.Add(1)
		statDialsBy[why].Add(1)
		conn, err := c.dialInSlot(ctx)
		if err == nil {
			c.conn = conn
			return nil
		}
		statDialFailures.Add(1)
		if single ||
			errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) ||
			!errors.As(err, &edbErr) ||
			!edbErr.Category(gelerr.ClientConnectionError) ||
			!edbErr.HasTag(gelerr.ShouldReconnect) ||
			time.Now().After(maxTime) {
			return err
		}

		time.Sleep(time.Duration(10+rnd.Intn(200)) * time.Millisecond)
	}
}

// dialInSlot dials once, in the slot of the dial gate its caller took, and
// gives the slot back however the dial ends. A dial that never returns, a
// panic in the code that reads the handshake, used to keep its slot: after
// DialConcurrency of them the pool opened no connection any more. Such a
// dial tells nothing about the server, so the backoff stays as it is
// (abandon), and it gave no connection, so Stats counts it as a failed
// dial. The panic is not recovered.
func (c *reconnectingConn) dialInSlot(
	ctx context.Context,
) (*protocolConnection, error) {
	returned := false
	defer func() {
		if !returned {
			statDialFailures.Add(1)
			c.dial.abandon()
		}
	}()

	conn, err := connect(ctx, c.Cfg, c.cacheCollection)
	returned = true
	c.dial.release(err)

	return conn, err
}

// ensureConnection reconnects to the server if not connected.
func (c *reconnectingConn) ensureConnection(ctx context.Context) error {
	if c.conn != nil && !c.conn.isClosed() && !c.isClosed {
		return nil
	}

	return c.reconnect(ctx, false, dialInPlace)
}

func (c *reconnectingConn) ScriptFlow(ctx context.Context, q *query) error {
	if e := c.ensureConnection(ctx); e != nil {
		return e
	}

	return c.borrowableConn.ScriptFlow(ctx, q)
}

func (c *reconnectingConn) granularFlow(
	ctx context.Context,
	q *query,
) error {
	if e := c.ensureConnection(ctx); e != nil {
		return e
	}

	return c.borrowableConn.granularFlow(ctx, q)
}

// Close closes the connection. Connections are not usable after they are
// closed.
func (c *reconnectingConn) Close() (err error) {
	return c.closeAs(CloseOther)
}

// closeAs is Close with the reason counted in Stats().Closes.
func (c *reconnectingConn) closeAs(why CloseReason) (err error) {
	if c.isClosed {
		return gelerrint.NewInterfaceError(
			"connection released more than once",
			nil,
		)
	}

	c.isClosed = true
	if c.conn != nil && !c.conn.isClosed() {
		err = c.conn.closeAs(why)
	}

	return err
}
