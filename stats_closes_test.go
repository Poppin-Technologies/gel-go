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
	"testing"

	gelint "github.com/geldata/gel-go/internal/client"
)

// TestStatsCountsConnectsAndPoolCloses: against a real server, each
// connection a warmed client opens is counted as established once and as a
// dial for the pool, and closing the client counts each one under the
// pool's shutdown.
func TestStatsCountsConnectsAndPoolCloses(t *testing.T) {
	o := opts
	o.Concurrency = 4
	c, err := CreateClient(o)
	if err != nil {
		t.Fatal(err)
	}

	before := Stats()
	if _, err := c.Warm(context.Background()); err != nil {
		_ = c.Close()
		t.Fatal(err)
	}
	warmed := Stats()
	if d := warmed.Connects - before.Connects; d != 4 {
		t.Fatalf("Warm established %d connections, want 4", d)
	}
	if d := warmed.DialsGrow - before.DialsGrow; d != 4 {
		t.Fatalf("Warm dialled %d times for the pool, want 4", d)
	}

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	closed := Stats()
	shutdown := gelint.ClosePoolShutdown
	if d := closed.Closes[shutdown] - warmed.Closes[shutdown]; d != 4 {
		t.Fatalf("Close counted %d pool shutdowns, want 4", d)
	}
	if got := CloseReasons()[shutdown].String(); got != "pool_shutdown" {
		t.Fatalf("the shutdown reason is named %q", got)
	}
}
