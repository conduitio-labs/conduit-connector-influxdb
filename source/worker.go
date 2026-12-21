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
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb"
	"github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb/api"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Worker struct {
	client        influxdb.Client
	organization  string
	bucket        string
	measurement   string
	cursor        Cursor
	done          map[string]struct{}
	keyField      string
	pollingPeriod time.Duration
	wg            *sync.WaitGroup
	ch            chan opencdc.Record
	errCh         chan<- error
	position      *Position
	retries       int
	// maxPerTimestamp caps cursor.Done (see ErrCursorTooLarge).
	maxPerTimestamp int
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
	wg *sync.WaitGroup,
	ch chan opencdc.Record,
	errCh chan<- error,
	position *Position,
	retries int,
	maxPerTimestamp int,
) {
	worker := &Worker{
		client:          client,
		organization:    organization,
		bucket:          bucket,
		measurement:     measurement,
		cursor:          cursor,
		done:            make(map[string]struct{}, len(cursor.Done)),
		keyField:        keyField,
		pollingPeriod:   pollingPeriod,
		wg:              wg,
		ch:              ch,
		errCh:           errCh,
		position:        position,
		retries:         retries,
		maxPerTimestamp: maxPerTimestamp,
	}

	for _, id := range cursor.Done {
		worker.done[id] = struct{}{}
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

			// Errors that a retry cannot change stop the source at once.
			if retries == 0 || errors.Is(err, ErrCursorTooLarge) || errors.Is(err, ErrResultsOutOfOrder) {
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
		After:        w.cursor.Time,
	}

	response, err := w.client.Query(ctx, request)
	if err != nil {
		return fmt.Errorf("error client query: %w", err)
	}
	defer func() { _ = response.Result.Close() }()

	return w.handleResult(ctx, response)
}

func (w *Worker) handleResult(ctx context.Context, response *api.QueryResponse) error {
	for response.Result.Next() {
		rec := response.Result.Record()
		ts := rec.Time()
		id := recordID(rec)

		switch {
		case ts.Before(w.cursor.Time):
			// The query reads from the cursor's time in time order; an older
			// record means that order does not hold, and the cursor could
			// skip records. Stop instead.
			// guard: results-in-time-order tests=TestPosition_OutOfOrderRefused
			return fmt.Errorf("%w: measurement %q returned %s after %s", ErrResultsOutOfOrder,
				w.measurement, ts.Format(time.RFC3339Nano), w.cursor.Time.Format(time.RFC3339Nano))
		case ts.Equal(w.cursor.Time):
			// Invariant 3: a record at the cursor's time is skipped only when
			// this exact point (field and series) was already emitted.
			// guard: cursor-done-set tests=TestSource_ResumeDeliversEveryFieldAndSeries
			if _, done := w.done[id]; done {
				continue
			}
		}

		// The cursor after this record. It is committed only once the
		// record is sent, so a record that was not sent is never marked done.
		next := Cursor{Time: ts, Done: []string{id}}
		if ts.Equal(w.cursor.Time) {
			// guard: cursor-cap tests=TestPosition_CursorCap
			if len(w.cursor.Done) >= w.maxPerTimestamp {
				return fmt.Errorf("%w: measurement %q has more than %d points at one timestamp; raise "+
					"cursor.maxPointsPerTimestamp (each record's position grows by about 35 bytes per point) or write "+
					"distinct timestamps", ErrCursorTooLarge, w.measurement, w.maxPerTimestamp)
			}

			next.Done = append(append(next.Done[:0], w.cursor.Done...), id)
		}

		key := opencdc.StructuredData{
			"measurement": rec.Measurement(),
			w.keyField:    rec.ValueByKey(w.keyField),
		}
		metadata, payload := influxdb.ParseRecord(rec)

		err := w.position.emit(w.measurement, next, func(pos opencdc.Position) error {
			select {
			case w.ch <- sdk.Util.Source.NewRecordCreate(pos, metadata, key, payload):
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

		if !ts.Equal(w.cursor.Time) {
			clear(w.done)
		}
		w.cursor = next
		w.done[id] = struct{}{}
	}

	// Result.Err is nil after a complete read. Wrapping it unconditionally
	// made every poll fail, so with retries 0 the worker stopped after its
	// first poll and the source went silent.
	if err := response.Result.Err(); err != nil {
		return fmt.Errorf("error handling response results: %w", err)
	}

	return nil
}
