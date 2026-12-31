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
