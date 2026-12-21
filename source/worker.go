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
	"sort"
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
	// lookback is the re-read window behind cursor.Time.
	lookback time.Duration
	// seen is the in-memory dedup set of the window, capped at maxSeen.
	seen    *seenSet
	maxSeen int
	// passBase is the start of the range the current pass reads.
	passBase time.Time
	// nextFloor is the floor once the current poll's re-scan completes: the
	// newest point in InfluxDB before the poll, minus lookback. A point
	// written after that has a time at or after it (the declared guarantee).
	nextFloor time.Time
	// rescan is true while the current pass re-scans from the floor; only a
	// re-scan moves the floor.
	rescan bool
	// resume is true until the first poll after a start from a position.
	resume bool
	// clockSkew is how far ahead of this clock a point's time may be.
	clockSkew time.Duration
	// latest is the poll's now + clockSkew: a later point is refused.
	latest time.Time
	// clock is time.Now, replaced in tests.
	clock func() time.Time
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
	lookback time.Duration,
	maxSeen int,
	clockSkew time.Duration,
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
		lookback:        lookback,
		resume:          !cursor.Time.IsZero(),
		clockSkew:       clockSkew,
		clock:           time.Now,
		seen:            newSeenSet(),
		maxSeen:         maxSeen,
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
			if retries == 0 || errors.Is(err, ErrCursorTooLarge) || errors.Is(err, ErrResultsOutOfOrder) ||
				errors.Is(err, ErrLookbackWindowTooLarge) || errors.Is(err, ErrPointInFuture) {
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
	newest, ok, err := w.client.Newest(ctx, w.organization, w.bucket, w.measurement)
	if err != nil {
		return fmt.Errorf("measurement %q: %w", w.measurement, err)
	}

	now := w.clock()
	w.latest = now.Add(w.clockSkew)

	// A point stamped beyond now + clockSkew (clock skew, bad or hostile
	// data) would move the floor past every point written later at normal
	// times. Stop instead.
	// guard: newest-not-in-future tests=TestWorker_FuturePointRefused|TestSource_FuturePointRefused
	if ok && newest.After(w.latest) {
		return w.futureError(newest)
	}

	// A point written from now on is at most lookback behind the newest
	// point in InfluxDB, so at or after newest - lookback. The newest point
	// counts as no later than now: a point within clockSkew ahead must not
	// move the floor past now - lookback, which caps one poll's move.
	// guard: floor-capped-at-now tests=TestWorker_SkewedPointDoesNotHideLaterPoints|TestSource_SkewedPointDoesNotHideLaterPoints
	if newest.After(now) {
		newest = now
	}

	// Every pass below ends at this host's now, the time the floor is capped
	// to. Without the bound InfluxDB cuts the range at its own now(): with
	// its clock behind this host's, the points between the two were not read
	// while the floor moved past them, and they were never read (14 of 60 in
	// the review's repro).

	w.nextFloor = w.cursor.Floor
	if f := newest.Add(-w.lookback); ok && f.After(w.nextFloor) {
		w.nextFloor = f
	}

	if w.resume {
		// After a restart, first read the points newer than the position, so
		// every restart makes progress however often it happens. Then re-scan
		// from the floor up to the position's time, for late writes; the
		// floor stays put until that re-scan completes.
		// guard: resume-new-points-first tests=TestPosition_FrequentRestartsMakeProgress|TestSource_FrequentRestartsMakeProgress
		t0 := w.cursor.Time
		// guard: resume-pass-bounded-by-host-now tests=TestWorker_ClockCasesLoseNothing
		if err := w.pass(ctx, t0, now, false); err != nil {
			return err
		}

		// guard: resume-rescan tests=TestPosition_LateWriteBeforeCrashDelivered|TestSource_LateWriteBeforeCrashDelivered
		if err := w.pass(ctx, w.cursor.Floor, t0.Add(time.Nanosecond), true); err != nil {
			return err
		}

		w.resume = false
	} else {
		// guard: pass-bounded-by-host-now tests=TestWorker_ClockCasesLoseNothing|TestSource_ServerClockBehindLosesNothing
		if err := w.pass(ctx, w.cursor.Floor, now, true); err != nil {
			return err
		}
	}

	w.cursor.Floor = w.nextFloor

	return nil
}

// pass reads [from, before) (before zero: up to now) and emits the points not
// yet emitted. rescan says whether the records it emits may move the floor.
func (w *Worker) pass(ctx context.Context, from, before time.Time, rescan bool) error {
	// An empty range (this host's clock stepped back behind the floor or the
	// position) reads nothing; Flux refuses it with an uncoded error.
	// guard: empty-range-skipped tests=TestWorker_HostClockStepsBack
	if !before.IsZero() && !from.Before(before) {
		return nil
	}

	response, err := w.client.Query(ctx, &api.QueryRequest{
		Organization: w.organization,
		Bucket:       w.bucket,
		Measurement:  w.measurement,
		After:        from,
		Before:       before,
	})
	if err != nil {
		return fmt.Errorf("error client query: %w", err)
	}
	defer func() { _ = response.Result.Close() }()

	w.passBase, w.rescan = from, rescan

	return w.handleResult(ctx, response)
}

// point is one record of a poll, taken out of the result.
type point struct {
	ts       time.Time
	id       string
	key      opencdc.StructuredData
	metadata opencdc.Metadata
	payload  opencdc.StructuredData
}

// handleResult emits the poll's points in the total order (time, recordID):
// the query returns them in time order, and the points of one timestamp are
// sorted by ID here, so the replay progress (Replay) names a prefix of that
// order.
func (w *Worker) handleResult(ctx context.Context, response *api.QueryResponse) error {
	// No later pass reads a point before this pass's start; drop those from
	// the dedup set, oldest first.
	if w.rescan {
		w.seen.pruneBefore(w.passBase.UnixNano())
	}

	var (
		group []point
		prev  time.Time // the previous record of this poll
	)

	for response.Result.Next() {
		rec := response.Result.Record()
		ts := rec.Time()

		// The query returns one table in time order, from the window start.
		// A record older than the previous one, or than the window, means
		// that order does not hold; stop instead of guessing what was skipped.
		// guard: results-in-time-order tests=TestPosition_OutOfOrderRefused|TestPosition_OutOfOrderWithinPoll
		if ts.Before(prev) || ts.Before(w.passBase) {
			return fmt.Errorf("%w: measurement %q returned a point out of time order", ErrResultsOutOfOrder, w.measurement)
		}

		prev = ts

		if len(group) > 0 && !ts.Equal(group[0].ts) {
			if err := w.emitGroup(ctx, group); err != nil {
				return err
			}

			group = group[:0]
		}

		// Defensive: every query ends at this host's now, so only a server
		// that ignores the range's stop returns such a point.
		// guard: point-not-in-future tests=TestWorker_FuturePointInResultsRefused
		if !w.latest.IsZero() && ts.After(w.latest) {
			return w.futureError(ts)
		}

		metadata, payload := influxdb.ParseRecord(rec)
		group = append(group, point{
			ts: ts, id: recordID(rec), metadata: metadata, payload: payload,
			key: opencdc.StructuredData{"measurement": rec.Measurement(), w.keyField: rec.ValueByKey(w.keyField)},
		})
	}

	if len(group) > 0 {
		if err := w.emitGroup(ctx, group); err != nil {
			return err
		}
	}

	// Result.Err is nil after a complete read. Wrapping it unconditionally
	// made every poll fail, so with retries 0 the worker stopped after its
	// first poll and the source went silent.
	if err := response.Result.Err(); err != nil {
		return fmt.Errorf("error handling response results: %w", err)
	}

	return nil
}

// emitGroup emits the points of one timestamp in ID order.
func (w *Worker) emitGroup(ctx context.Context, group []point) error {
	sort.Slice(group, func(i, j int) bool { return group[i].id < group[j].id })

	for _, p := range group {
		if err := w.emitOne(ctx, p); err != nil {
			return err
		}
	}

	return nil
}

// emitOne emits p unless it was already emitted: in this run (seen), or
// before a restart (the restored replay progress, or the position's points
// at its newest time).
func (w *Worker) emitOne(ctx context.Context, p point) error {
	k := doneKey(p.ts, p.id)

	// Invariant 3: a point is skipped only when this exact point (time, field
	// and series) is proven emitted.
	// guard: window-done-set tests=TestSource_LateWriteInWindowDeliveredOnce|TestPosition_DoneSetSkipsOnlyEmittedPoints
	if w.seen.has(k) {
		return nil
	}

	if w.doneAtTime(p) {
		w.remember(k, p.ts)

		return nil
	}

	// guard: lookback-cap tests=TestPosition_LookbackCap
	if w.seen.len() >= w.maxSeen {
		return fmt.Errorf("%w: measurement %q has more than %d points in one lookback window (%s); shorten lookback, "+
			"or split the data across more measurements", ErrLookbackWindowTooLarge, w.measurement, w.maxSeen, w.lookback)
	}

	next, err := w.cursorAfter(p)
	if err != nil {
		return err
	}

	err = w.position.emit(w.measurement, next, func(pos opencdc.Position) error {
		select {
		case w.ch <- sdk.Util.Source.NewRecordCreate(pos, p.metadata, p.key, p.payload):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		// Never skip a record: one that cannot carry its position is not
		// sent, and the poll fails.
		return err
	}

	if p.ts.After(w.cursor.Time) {
		clear(w.done)
	}

	if !p.ts.Before(next.Time) {
		w.done[p.id] = struct{}{}
	}

	w.cursor = next
	w.remember(k, p.ts)

	return nil
}

// cursorAfter is the position cursor once p is emitted: the newest time and
// the points emitted at exactly it (capped). A late point leaves it unchanged.
func (w *Worker) cursorAfter(p point) (Cursor, error) {
	next := Cursor{Time: w.cursor.Time, Done: w.cursor.Done, Floor: w.cursor.Floor}

	switch {
	case p.ts.After(w.cursor.Time):
		next = Cursor{Time: p.ts, Done: []string{p.id}, Floor: w.cursor.Floor}
	case p.ts.Equal(w.cursor.Time):
		// guard: cursor-cap tests=TestPosition_CursorCap
		if len(w.cursor.Done) >= w.maxPerTimestamp {
			return Cursor{}, fmt.Errorf("%w: measurement %q has more than %d points at one timestamp; raise "+
				"cursor.maxPointsPerTimestamp (each record's position grows by about 35 bytes per point) or write "+
				"distinct timestamps", ErrCursorTooLarge, w.measurement, w.maxPerTimestamp)
		}

		next.Done = append(append([]string(nil), w.cursor.Done...), p.id)
	}

	// In a re-scan every point from the floor up to p that was in InfluxDB
	// when the pass began is now emitted, and a point written later is at or
	// after nextFloor, so a restart can re-scan from min(p, nextFloor).
	// guard: floor-moves-in-rescan tests=TestPosition_FloorMovesOnlyInRescan|TestPosition_LateWriteBeforeCrashDelivered
	if w.rescan {
		// Both are at or after the current floor: p is read from it, and
		// nextFloor starts from it. So the floor only moves forward.
		next.Floor = p.ts
		if w.nextFloor.Before(p.ts) {
			next.Floor = w.nextFloor
		}
	}

	return next, nil
}

// doneAtTime reports whether p is one of the points the position records as
// emitted at its newest time.
func (w *Worker) doneAtTime(p point) bool {
	if !p.ts.Equal(w.cursor.Time) {
		return false
	}

	_, ok := w.done[p.id]

	return ok
}

// doneKey is a point's identity in the in-memory dedup set: its time in Unix
// nanoseconds and its recordID.
func doneKey(ts time.Time, id string) string {
	return fmt.Sprintf("%d/%s", ts.UnixNano(), id)
}

// remember adds a point to the dedup set if a later pass can read it again:
// later passes start at nextFloor or after.
func (w *Worker) remember(k string, ts time.Time) {
	// guard: seen-from-next-floor tests=TestWorker_SeenBoundedByWindow
	if !ts.Before(w.nextFloor) {
		w.seen.add(k, ts.UnixNano())
	}
}

// futureError is ErrPointInFuture for a point at ts.
func (w *Worker) futureError(ts time.Time) error {
	return fmt.Errorf("%w: measurement %q has a point at %s, more than clockSkew (%s) after this host's time %s; "+
		"delete or correct the point, fix the writer's clock, or raise clockSkew", ErrPointInFuture, w.measurement,
		ts.Format(time.RFC3339Nano), w.clockSkew, w.latest.Add(-w.clockSkew).Format(time.RFC3339Nano))
}
