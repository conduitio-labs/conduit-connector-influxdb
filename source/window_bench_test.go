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

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
)

// BenchmarkEmit_FullWindow measures the per-record cost with a full 5m
// window at 1,000 points/s (300,000 points in the dedup set): the old
// full-scan prune after every record managed about 580 records/s here.
func BenchmarkEmit_FullWindow(b *testing.B) {
	const window = 300_000

	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	ch := make(chan opencdc.Record, 1024)
	w := &Worker{
		measurement: "m", keyField: "host", ch: ch, position: NewPosition(), wg: &sync.WaitGroup{},
		done: map[string]struct{}{}, maxPerTimestamp: 1000, lookback: 5 * time.Minute,
		seen: newSeenSet(), maxSeen: window + b.N + 1,
	}

	for i := 0; i < window; i++ {
		ts := base.Add(time.Duration(i) * time.Millisecond)
		w.seen.add(doneKey(ts, fmt.Sprintf("%032x", i)), ts.UnixNano())
	}

	w.cursor = Cursor{Time: base.Add(window * time.Millisecond)}

	go func() {
		for range ch {
		}
	}()

	ctx := context.Background()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		ts := w.cursor.Time.Add(time.Millisecond)
		if err := w.emitOne(ctx, point{
			ts: ts, id: fmt.Sprintf("%032x", window+i), key: opencdc.StructuredData{},
			metadata: opencdc.Metadata{}, payload: opencdc.StructuredData{"f": 1.0},
		}); err != nil {
			b.Fatal(err)
		}

		if i%1000 == 0 { // a poll boundary: prune once
			w.seen.pruneBefore(w.cursor.Time.Add(-w.lookback).UnixNano())
		}
	}

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "records/s")
}

// BenchmarkSeenSet_Memory reports the heap bytes per point of the dedup set.
func BenchmarkSeenSet_Memory(b *testing.B) {
	const n = 300_000

	var before, after runtime.MemStats

	for i := 0; i < b.N; i++ {
		runtime.GC()
		runtime.ReadMemStats(&before)

		s := newSeenSet()
		base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
		for j := 0; j < n; j++ {
			ts := base.Add(time.Duration(j) * time.Millisecond)
			s.add(doneKey(ts, fmt.Sprintf("%032x", j)), ts.UnixNano())
		}

		runtime.GC()
		runtime.ReadMemStats(&after)
		b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/n, "bytes/point")
		runtime.KeepAlive(s)
	}
}
