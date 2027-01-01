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

import "reflect"

// One query can be sent more than once: withRetries runs a bare statement
// again after a conflict, and the server refuses a colliding write at its
// commit, after the rows of that try went out. So what a try read is the
// caller's only once the call returns without an error. Two rules keep it
// that way:
//
//   - every try starts from the caller's value as it was handed in
//     (beginAnswer): the slice of Query and QuerySQL is empty, the one value
//     of QuerySingle and the JSON methods is put back;
//   - a try stores its rows into the caller's slice only when its answer
//     ended without an error (execute1pX, execute2pX), and a call that ends
//     in an error hands back nothing of what its tries read (dropAnswer in
//     RunQuery).
//
// Before, the slice was emptied once per query and every try added its rows
// to it, error or not: a statement that was tried again handed back the
// refused try's rows in front of the stored ones, and a single value kept
// the refused try's row when the next try answered none.
//
// What the copy of a single value does not cover: it is shallow, so memory
// the value points to below its first level (the elements of a slice in a
// struct, a map) can still hold what a refused try decoded. And it reads the
// whole value: a value that another goroutine writes while the query runs
// was never safe to hand in, and is a data race now.

// beginAnswer starts one try and returns the slice it collects its rows in.
func (q *query) beginAnswer() reflect.Value {
	q.dropAnswer()
	return q.out
}

// dropAnswer leaves the caller's value as it was handed in.
func (q *query) dropAnswer() {
	switch {
	case !q.out.IsValid():
		// Execute reads no rows and has no out value.
	case q.flat():
		if q.handedIn.IsValid() {
			q.out.Set(q.handedIn)
		}
	case q.nilRows:
		// a nil slice is handed back nil, not empty
		q.out.SetZero()
	default:
		q.out.SetLen(0)
	}
}

// keepHandedIn is called before a try decodes into the caller's single
// value. It copies the value the first time. The rows of a slice are decoded
// into values of their own and need no copy.
func (q *query) keepHandedIn() {
	if !q.handedIn.IsValid() {
		q.handedIn = reflect.New(q.out.Type()).Elem()
		q.handedIn.Set(q.out)
	}

	// A decoder writes into the array a slice already points to when that
	// array is large enough. It is the caller's, the copy shares it and an
	// argument of the same statement may be it: a try decodes into a slice
	// of its own.
	if q.out.Kind() == reflect.Slice && q.out.Cap() > 0 {
		q.out.Set(reflect.MakeSlice(q.out.Type(), 0, 0))
	}
}

// A try can also end with no answer that can be read. Two rules keep that
// from reading as an answer.
//
// "No row yet" is not an error beside a real one (andErr). A single value
// starts at ErrZeroResults, and that stood in front of whatever went wrong
// before the first row. A connection that dropped there read as "no row": a
// NoDataError for a plain value, an optional value unset with no error at
// all, and a read that was not asked again on a new connection.
//
// The other way round, an answer that is complete stands. A connection that
// drops behind ReadyForCommand can reach the reading loop before it leaves
// (the reader picks at random between "done" and what has arrived), and it
// is the next statement's to find: "no row" in full is "no row", and a
// write whose answer is known is not told to try again.
//
// The same holds one step later, where the flow hands the reader back
// behind the answer (endAnswer in edgedb.go): a connection found dead there
// is the next statement's to find, and a write the database stored is never
// called failed. An answer cut before ReadyForCommand did not arrive whole
// and stays the connection's error.
//
// And the answer ends at ReadyForCommand. A server that shuts down can say
// so behind it, an ErrorResponse before it hangs up. That message belongs to
// no statement: the reading loops stop at ReadyForCommand and leave it to
// the loop that reads a connection at rest (releaseReader).
//
// A layout that cannot be read into the out value skips its rows (execute1pX,
// execute2pX). The server describes an answer anew when the statement's
// layout is not the one the client sent the ids of, as after a migration
// under running code, and sends the rows all the same. When the out value
// does not fit the new layout there are no decoders for them: the caller
// gets that error, the answer is read to its end and the connection stays
// in step. The error says that the statement was sent: the same text also
// comes from the check before sending, and a write has run in this case.
// The rows used to be decoded through the nil decoders, and that panic left
// RunQuery with the connection's reader never handed back: the pool lost
// the connection.

// andErr adds e to what went wrong so far in a try.
func andErr(err, e error) error {
	switch {
	case e == nil:
		return err
	case err == ErrZeroResults:
		return e
	default:
		return wrapAll(err, e)
	}
}
