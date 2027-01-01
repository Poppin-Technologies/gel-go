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
	"net"
	"sync"
	"testing"
	"time"

	types "github.com/geldata/gel-go/geltypes"
	"github.com/geldata/gel-go/internal"
	"github.com/geldata/gel-go/internal/cache"
	"github.com/geldata/gel-go/internal/codecs"
)

// newPlayedPool is a pool of ONE connection whose dials are played: the n-th
// dial gets a connection over an in-memory pipe, and servers[n] is handed
// the other end to stand in for Gel. A dial past the list fails. line(n) is
// the n-th connection that was dialled.
func newPlayedPool(
	t *testing.T,
	version internal.ProtocolVersion,
	servers ...func(server net.Conn),
) (p *Pool, line func(n int) *protocolConnection) {
	t.Helper()
	closed := false
	p = &Pool{
		isClosed:             &closed,
		isClosedMutex:        &sync.RWMutex{},
		potentialConnsMutext: &sync.Mutex{},
		freeConns:            make(chan func() *transactableConn, 1),
		Concurrency:          1,
		Cfg:                  &connConfig{},
		cacheCollection: cacheCollection{
			typeIDCache:       cache.New(10),
			inCodecCache:      cache.New(10),
			outCodecCache:     cache.New(10),
			capabilitiesCache: cache.New(10),
		},
	}

	var (
		mu      sync.Mutex
		dialled []*protocolConnection
	)
	old := connect
	t.Cleanup(func() { connect = old })
	connect = func(
		_ context.Context,
		_ *connConfig,
		caches cacheCollection,
	) (*protocolConnection, error) {
		mu.Lock()
		defer mu.Unlock()
		n := len(dialled)
		if n >= len(servers) {
			return nil, errors.New("no played connection is left to dial")
		}

		pc, server, r := newDrainablePipeConn(t)
		pc.protocolVersion = version
		pc.stateCodec = codecs.NoOpEncoder
		pc.cacheCollection = caches
		// no idle timer: a released connection waits in the pool as it is
		pc.SystemConfig.SessionIdleTimeout = types.NewOptionalDuration(0)
		// Its close is counted. The test closes it through the socket at
		// its end, so that close counts here and not in the next test.
		pc.soc.markEstablished()
		t.Cleanup(func() { _ = pc.soc.Close() })
		if err := pc.releaseReader(r); err != nil {
			return nil, err
		}
		servers[n](server)
		dialled = append(dialled, pc)

		return pc, nil
	}

	return p, func(n int) *protocolConnection {
		mu.Lock()
		defer mu.Unlock()
		return dialled[n]
	}
}

// poolQuery runs playedCmd on a connection of the pool, the way an entry
// point of the client does. A decoder that is not nil reads the rows.
func poolQuery(
	t *testing.T,
	p *Pool,
	method string,
	out interface{},
	decoder codecs.Decoder,
) error {
	t.Helper()
	cfg := primePlayed(t, p.cacheCollection, method, out, 3, decoder)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return p.With(ctx, func(conn *PoolConn) error {
		return RunQuery(
			ctx, conn, method, playedCmd, out, nil, nil, cfg, false)
	})
}
