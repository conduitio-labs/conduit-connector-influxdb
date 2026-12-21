// Copyright © 2025 Meroxa, Inc.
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

package source

import "container/heap"

// seenSet is the in-memory dedup set of one measurement's lookback window:
// the point keys emitted (or proven emitted) with a time inside the window.
// Membership is a map; expiry is a min-heap by time, so pruning the points
// that left the window costs O(k log n) for the k points removed, not a scan
// of the whole set.
type seenSet struct {
	keys map[string]struct{}
	exp  expiryHeap
}

type expiry struct {
	nanos int64
	key   string
}

type expiryHeap []expiry

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].nanos < h[j].nanos }
func (h expiryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *expiryHeap) Push(x any)        { *h = append(*h, x.(expiry)) } //nolint:forcetypeassert // only expiry is pushed

func (h *expiryHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]

	return x
}

func newSeenSet() *seenSet {
	return &seenSet{keys: make(map[string]struct{})}
}

func (s *seenSet) has(key string) bool {
	_, ok := s.keys[key]

	return ok
}

func (s *seenSet) add(key string, nanos int64) {
	if _, ok := s.keys[key]; ok {
		return
	}

	s.keys[key] = struct{}{}
	heap.Push(&s.exp, expiry{nanos: nanos, key: key})
}

func (s *seenSet) len() int { return len(s.keys) }

// pruneBefore drops every key with a time before nanos.
func (s *seenSet) pruneBefore(nanos int64) {
	for len(s.exp) > 0 && s.exp[0].nanos < nanos {
		e := heap.Pop(&s.exp).(expiry) //nolint:forcetypeassert // only expiry is pushed
		delete(s.keys, e.key)
	}
}
