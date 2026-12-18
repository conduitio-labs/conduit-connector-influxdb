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
	"sync"
	"time"

	"github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb"
	"github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb/api"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Worker struct {
	client       influxdb.Client
	organization string
	bucket       string
	measurement  string
	cursor       Cursor
	// seen is the in-memory dedup set: doneKey of every point emitted with a
	// time within the lookback window of cursor.Time. It is never persisted,
	// so the position does not grow with the data rate.
	seen          map[string]int64
	lookback      time.Duration
	keyField      string
	pollingPeriod time.Duration
	wg            *sync.WaitGroup
	ch            chan opencdc.Record
	errCh         chan<- error
	position      *Position
	retries       int
}

// NewWorker create a new worker goroutine and starts polling elasticsearch for new records.
func NewWorker(
	ctx context.Context,
	client influxdb.Client,
	organization string,
	bucket string,
	measurement string,
	cursor Cursor,
	keyField string,
	pollingPeriod time.Duration,
	lookback time.Duration,
	wg *sync.WaitGroup,
	ch chan opencdc.Record,
	errCh chan<- error,
	position *Position,
	retries int,
) {
	worker := &Worker{
		client:        client,
		organization:  organization,
		bucket:        bucket,
		measurement:   measurement,
		cursor:        cursor,
		seen:          make(map[string]int64, len(cursor.Done)),
		lookback:      lookback,
		keyField:      keyField,
		pollingPeriod: pollingPeriod,
		wg:            wg,
		ch:            ch,
		errCh:         errCh,
		position:      position,
		retries:       retries,
	}

	// After a restart only the points at exactly the position's time are
	// proven emitted; the rest of the window is re-read and re-emitted
	// (at-least-once).
	for _, id := range cursor.Done {
		worker.seen[doneKey(cursor.Time, id)] = cursor.Time.UnixNano()
	}

	go worker.start(ctx)
}

func (w *Worker) start(ctx context.Context) {
	defer w.wg.Done()
	retries := w.retries

	for {
		err := w.processRequest(ctx)
		if err != nil {
			// A stop cancels the context mid-query; that is not a failure
			// and must not be reported as one.
			if ctx.Err() != nil {
				return
			}

			if retries == 0 {
				sdk.Logger(ctx).Err(err).Str("measurement", w.measurement).Msg("retries exhausted, worker shutting down")
				// The source reports this from Read (ErrPollingStopped), so the
				// pipeline stops instead of waiting forever for records.
				w.errCh <- fmt.Errorf("%w: measurement %q: %w", ErrPollingStopped, w.measurement, err)
				return
			}
			retries--
		} else {
			retries = w.retries
		}

		// Wait one polling period before the next query, after a successful
		// poll as well as after a failed one.
		select {
		case <-ctx.Done():
			sdk.Logger(ctx).Debug().Msg("worker shutting down...")
			return
		case <-time.After(w.pollingPeriod):
		}
	}
}

func (w *Worker) processRequest(ctx context.Context) error {
	request := &api.QueryRequest{
		Organization: w.organization,
		Bucket:       w.bucket,
		Measurement:  w.measurement,
		// The lookback window: points written late into it are read on a
		// later poll; Done keeps the ones already emitted from repeating.
		After: w.windowStart(),
	}

	response, err := w.client.Query(ctx, request)
	if err != nil {
		return fmt.Errorf("error client query: %w", err)
	}
	defer func() { _ = response.Result.Close() }()

	return w.handleResult(ctx, response)
}

// windowStart is the start of the lookback window, Time - lookback, or the
// zero time (read everything) for a measurement that has read nothing.
func (w *Worker) windowStart() time.Time {
	if w.cursor.Time.IsZero() {
		return time.Time{}
	}

	return w.cursor.Time.Add(-w.lookback)
}

func (w *Worker) handleResult(ctx context.Context, response *api.QueryResponse) error {
	var prev time.Time // the previous record of this poll

	for response.Result.Next() {
		rec := response.Result.Record()
		ts := rec.Time()

		// The query returns one table in time order. A record older than the
		// previous one means that order does not hold; stop instead of
		// guessing what was skipped.
		// guard: results-in-time-order tests=TestPosition_OutOfOrderRefused
		if ts.Before(prev) || ts.Before(w.windowStart()) {
			return fmt.Errorf("%w: measurement %q returned %s after %s", ErrResultsOutOfOrder,
				w.measurement, ts.Format(time.RFC3339Nano), maxTime(prev, w.windowStart()).Format(time.RFC3339Nano))
		}
		prev = ts

		id := recordID(rec)
		key := doneKey(ts, id)

		// Invariant 3: a point in the window is skipped only when this exact
		// point (time, field and series) was already emitted.
		// guard: window-done-set tests=TestSource_LateWriteInWindowDeliveredOnce
		if _, done := w.seen[key]; done {
			continue
		}

		// The position cursor after this record. It is committed only once
		// the record is sent, so a record that was not sent is never covered.
		next := w.cursorAfter(ts, id)

		recKey := opencdc.StructuredData{
			"measurement": rec.Measurement(),
			w.keyField:    rec.ValueByKey(w.keyField),
		}
		metadata, payload := influxdb.ParseRecord(rec)

		err := w.position.emit(w.measurement, next, func(pos opencdc.Position) error {
			select {
			case w.ch <- sdk.Util.Source.NewRecordCreate(pos, metadata, recKey, payload):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil {
			// Never skip a record: one that cannot carry its position is
			// not sent, and the poll fails.
			return err
		}

		w.cursor = next
		w.seen[key] = ts.UnixNano()
		w.pruneSeen()
	}

	// Result.Err is nil after a complete read. Wrapping it unconditionally
	// made every poll fail, so with retries 0 the worker stopped after its
	// first poll and the source went silent.
	if err := response.Result.Err(); err != nil {
		return fmt.Errorf("error handling response results: %w", err)
	}

	return nil
}

// cursorAfter is the position cursor once the point (ts, id) is emitted. It
// stays small whatever the data rate: Time is the newest point time, and Done
// the IDs of the points emitted at exactly that time. A late point (older than
// Time) leaves it unchanged; after a restart the window is re-read, so a late
// point is re-emitted rather than skipped.
func (w *Worker) cursorAfter(ts time.Time, id string) Cursor {
	switch {
	case ts.After(w.cursor.Time):
		return Cursor{Time: ts, Done: []string{id}}
	case ts.Equal(w.cursor.Time):
		return Cursor{Time: ts, Done: append(append([]string(nil), w.cursor.Done...), id)}
	default:
		return w.cursor
	}
}

// pruneSeen drops in-memory dedup entries older than the lookback window,
// which the next poll no longer reads, so the set holds at most one window.
func (w *Worker) pruneSeen() {
	start := w.windowStart().UnixNano()

	for k, n := range w.seen {
		// guard: window-prune tests=TestWorker_SeenBoundedByWindow
		if n < start {
			delete(w.seen, k)
		}
	}
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}

	return b
}
