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
	"testing"
	"time"
)

// TestCrashWhileTheHandshakeIsReadClosesTheSocket: the server's first
// message of the handshake is cut short, and the client's code panics as
// it reads the protocol version out of it. The socket was opened a moment
// before and no connection owned it yet, so it stayed open behind the
// panic, for good when the dial's ctx has no deadline, and the goroutine
// that reads it stayed with its buffers. Now the socket is closed where
// the handshake crashed and that goroutine leaves. Behind the cut message
// the server sends more than the reader's channel holds: what would keep
// that goroutine parked on a socket that is closed.
func TestCrashWhileTheHandshakeIsReadClosesTheSocket(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})

	// The server takes the client's first message, answers, and says when
	// the client has hung up. One byte stands where the version's four
	// belong.
	hungUp := make(chan struct{})
	go func() {
		defer close(hungUp)
		answer := append(
			frame(ServerHandshake, []byte{3}),
			make([]byte, 3*256*1024)...,
		)
		buf := make([]byte, 64*1024)
		if _, err := server.Read(buf); err != nil {
			return
		}
		if _, err := server.Write(answer); err != nil {
			return
		}
		for {
			if _, err := server.Read(buf); err != nil {
				return
			}
		}
	}()

	before := socketReaders()
	crash := func() (crash interface{}) {
		defer func() { crash = recover() }()
		_, err := handshake(
			context.Background(),
			&autoClosingSocket{conn: client},
			&connConfig{},
			cacheCollection{},
		)
		return err
	}()
	if _, ok := crash.(runtime.Error); !ok {
		t.Fatalf("the caller got %v, want the crash of the reading code "+
			"as it was", crash)
	}

	select {
	case <-hungUp:
	case <-time.After(time.Second):
		t.Fatal("the socket of the dial that crashed is still open")
	}
	for wait := 0; socketReaders() > before; wait++ {
		if wait == 200 {
			t.Fatalf("%d goroutine(s) still read the socket of the dial "+
				"that crashed", socketReaders()-before)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
