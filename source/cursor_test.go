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
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb/api"
	"github.com/conduitio/conduit-commons/opencdc"
	influxapi "github.com/influxdata/influxdb-client-go/v2/api"
)

const csvHead = `#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339Nano,double,string,string,string
#group,false,false,true,true,false,false,true,true,true
#default,_result,,,,,,,,
,result,table,_start,_stop,_time,_value,_field,_measurement,host
`

func response(rows ...string) *api.QueryResponse {
	body := csvHead + strings.Join(rows, "\n") + "\n"

	return &api.QueryResponse{Result: influxapi.NewQueryTableResult(io.NopCloser(strings.NewReader(body)))}
}

func row(ts, value, field, host string) string {
	return ",,0,2026-01-01T00:00:00Z,2027-01-01T00:00:00Z," + ts + "," + value + "," + field + ",m," + host
}

func newTestWorker(c Cursor) (*Worker, chan opencdc.Record) {
	ch := make(chan opencdc.Record, 16)
	w := &Worker{
		measurement: "m", keyField: "host", cursor: c, done: map[string]struct{}{}, ch: ch,
		position: NewPosition(), wg: &sync.WaitGroup{}, maxPerTimestamp: 1000, seen: newSeenSet(), maxSeen: 1000,
		clock: time.Now, clockSkew: time.Minute,
	}

	for _, id := range c.Done {
		w.done[id] = struct{}{}
	}

	return w, ch
}

// At the cursor's time only the points already emitted (field and series)
// are skipped: another field, or another series of the same field, at the
// same time is delivered.
func TestPosition_DoneSetSkipsOnlyEmittedPoints(t *testing.T) {
	ts := "2026-06-01T00:00:01Z"

	// Learn the ID of (f1, host=a) the way the worker computes it.
	w0, ch0 := newTestWorker(Cursor{})
	if err := w0.handleResult(context.Background(), response(row(ts, "1", "f1", "a"))); err != nil {
		t.Fatal(err)
	}
	<-ch0

	at, _ := time.Parse(time.RFC3339Nano, ts)
	w, ch := newTestWorker(Cursor{Time: at, Done: w0.cursor.Done})

	err := w.handleResult(context.Background(), response(
		row(ts, "1", "f1", "a"), // emitted before: skipped
		row(ts, "2", "f2", "a"), // other field
		row(ts, "3", "f1", "b"), // other series
		row("2026-06-01T00:00:02Z", "4", "f1", "a"),
	))
	if err != nil {
		t.Fatal(err)
	}

	close(ch)

	var got []string
	for r := range ch {
		for k, v := range r.Payload.After.(opencdc.StructuredData) {
			got = append(got, k+"="+strconv.FormatFloat(v.(float64), 'f', -1, 64))
		}
	}

	// The points of one timestamp are emitted in ID order, not result order.
	sort.Strings(got)
	if strings.Join(got, " ") != "f1=3 f1=4 f2=2" {
		t.Fatalf("emitted %v, want f2=2 f1=3 f1=4 (only the already emitted f1@a skipped)", got)
	}
}

// A record older than the cursor means the query's time order does not
// hold; the poll stops instead of guessing.
func TestPosition_OutOfOrderRefused(t *testing.T) {
	at, _ := time.Parse(time.RFC3339Nano, "2026-06-01T00:00:02Z")
	w, _ := newTestWorker(Cursor{Time: at})
	w.passBase = at

	err := w.handleResult(context.Background(), response(row("2026-06-01T00:00:01Z", "1", "f1", "a")))
	if !errors.Is(err, ErrResultsOutOfOrder) {
		t.Fatalf("got %v, want %v", err, ErrResultsOutOfOrder)
	}
}

// A v0.1.0 position cannot be resumed without risking a skip, so it is
// refused with a code; an empty one starts from the beginning.
func TestPosition_V1(t *testing.T) {
	_, err := ParseSDKPosition(opencdc.Position(`{"measurements":{"m":"2026-06-01T00:00:02Z"}}`))
	if !errors.Is(err, ErrPositionV1Unverifiable) {
		t.Fatalf("v1 position: %v, want %v", err, ErrPositionV1Unverifiable)
	}

	p, err := ParseSDKPosition(opencdc.Position(`{"measurements":{"m":"0001-01-01T00:00:00Z"}}`))
	if err != nil || len(p.Cursors) != 0 {
		t.Fatalf("v1 position with nothing read: %v, %v", p, err)
	}

	_, err = ParseSDKPosition(opencdc.Position(`{"version":3,"cursors":{}}`))
	if !errors.Is(err, ErrPositionUnsupported) {
		t.Fatalf("version 3: %v, want %v", err, ErrPositionUnsupported)
	}
}

// A record whose send fails (the source stopping) must not be covered by
// the shared position: a record of another measurement sent afterwards would
// carry it, and a resume after that record would skip the unsent one.
func TestPosition_UnsentRecordNotCovered(t *testing.T) {
	p := NewPosition()
	at := time.Date(2026, 6, 1, 0, 0, 1, 0, time.UTC)

	if err := p.emit("a", Cursor{Time: at, Done: []string{"x"}}, func(opencdc.Position) error { return context.Canceled }); err == nil {
		t.Fatal("emit returned nil for a failed send")
	}

	var carried opencdc.Position
	if err := p.emit("b", Cursor{Time: at}, func(pos opencdc.Position) error { carried = pos; return nil }); err != nil {
		t.Fatal(err)
	}

	got, err := ParseSDKPosition(carried)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := got.Cursors["a"]; ok {
		t.Fatalf("b's record carries a's unsent cursor: %s", carried)
	}
}

// More points at one timestamp than cursor.maxPointsPerTimestamp stop the
// source with a code instead of growing the position (every record carries
// it) without bound.
func TestPosition_CursorCap(t *testing.T) {
	w, ch := newTestWorker(Cursor{})
	w.maxPerTimestamp = 3

	ts := "2026-06-01T00:00:01Z"
	err := w.handleResult(context.Background(), response(
		row(ts, "1", "f1", "a"), row(ts, "2", "f1", "b"), row(ts, "3", "f1", "c"), row(ts, "4", "f1", "d"),
	))
	if !errors.Is(err, ErrCursorTooLarge) {
		t.Fatalf("got %v, want %v", err, ErrCursorTooLarge)
	}

	if len(ch) != 3 || len(w.cursor.Done) != 3 {
		t.Fatalf("emitted %d records, cursor holds %d: want 3 and 3 (the fourth is not emitted)", len(ch), len(w.cursor.Done))
	}
}

// Different tag sets never share an ID: tag a = "b=c" and tag "a=b" = "c"
// joined as text are both "a=b=c".
func TestRecordID_NoCollision(t *testing.T) {
	body := "#datatype,string,long,dateTime:RFC3339,dateTime:RFC3339,dateTime:RFC3339Nano,double,string,string,string,string\n" +
		"#group,false,false,true,true,false,false,true,true,true,true\n#default,_result,,,,,,,,,\n" +
		",result,table,_start,_stop,_time,_value,_field,_measurement,a,a=b\n" +
		",,0,2026-01-01T00:00:00Z,2027-01-01T00:00:00Z,2026-06-01T00:00:01Z,1,f,m,b=c,\n" +
		",,0,2026-01-01T00:00:00Z,2027-01-01T00:00:00Z,2026-06-01T00:00:01Z,1,f,m,,c\n"

	res := influxapi.NewQueryTableResult(io.NopCloser(strings.NewReader(body)))

	var ids []string
	for res.Next() {
		ids = append(ids, recordID(res.Record()))
	}

	if len(ids) != 2 || ids[0] == ids[1] {
		t.Fatalf("ids %v: two different tag sets share an ID", ids)
	}
}

// A record older than the previous record of the same poll means the query's
// time order does not hold: the poll stops.
func TestPosition_OutOfOrderWithinPoll(t *testing.T) {
	w, _ := newTestWorker(Cursor{})

	err := w.handleResult(context.Background(), response(
		row("2026-06-01T00:00:02Z", "1", "f1", "a"),
		row("2026-06-01T00:00:01Z", "2", "f1", "a"),
	))
	if !errors.Is(err, ErrResultsOutOfOrder) {
		t.Fatalf("got %v, want %v", err, ErrResultsOutOfOrder)
	}
}

// More points in one window than lookback.maxPoints stop the source with a
// code instead of growing memory without bound.
func TestPosition_LookbackCap(t *testing.T) {
	w, ch := newTestWorker(Cursor{})
	w.lookback, w.maxSeen = time.Hour, 3

	err := w.handleResult(context.Background(), response(
		row("2026-06-01T00:00:01Z", "1", "f1", "a"), row("2026-06-01T00:00:02Z", "1", "f1", "a"),
		row("2026-06-01T00:00:03Z", "1", "f1", "a"), row("2026-06-01T00:00:04Z", "1", "f1", "a"),
	))
	if !errors.Is(err, ErrLookbackWindowTooLarge) || len(ch) != 3 {
		t.Fatalf("got %v and %d records, want %v after 3", err, len(ch), ErrLookbackWindowTooLarge)
	}
}

// storeClient is an in-memory measurement: field1 points of host a, one
// per time. Query returns [After, Before) in time order.
//
// It models InfluxDB's range(): a query with no stop ends at the server's
// own now() (serverNow, real time when unset), which can differ from the
// worker's clock; an empty range is an error, as in Flux.
type storeClient struct {
	fakeClient
	points    []time.Time
	newest    time.Time        // when set, what Newest reports
	serverNow func() time.Time // InfluxDB's clock
	// ignoreStop models a server that returns points past the range's stop.
	ignoreStop bool
}

func (c *storeClient) Query(_ context.Context, r *api.QueryRequest) (*api.QueryResponse, error) {
	stop := r.Before
	if stop.IsZero() {
		stop = time.Now()
		if c.serverNow != nil {
			stop = c.serverNow()
		}
	}

	if !r.After.Before(stop) {
		return nil, errors.New("cannot query an empty range")
	}

	var rows []string

	for i, ts := range c.points {
		if ts.Before(r.After) || (!c.ignoreStop && !ts.Before(stop)) {
			continue
		}

		rows = append(rows, row(ts.Format(time.RFC3339Nano), strconv.Itoa(i), "f1", "a"))
	}

	return response(rows...), nil
}

func (c *storeClient) Newest(context.Context, string, string, string) (time.Time, bool, error) {
	if !c.newest.IsZero() {
		return c.newest, true, nil
	}

	if len(c.points) == 0 {
		return time.Time{}, false, nil
	}

	return c.points[len(c.points)-1], true, nil
}

func secs(n int) time.Time { return time.Date(2026, 6, 1, 0, 0, n, 0, time.UTC) }

func storeOf(n int) *storeClient {
	c := &storeClient{}
	for i := 0; i < n; i++ {
		c.points = append(c.points, secs(i))
	}

	return c
}

// The dedup set holds only points a later pass can read again: from the
// next floor (newest - lookback) on. A backlog read in one pass (a new
// measurement, or the catch-up after downtime) does not fill it.
func TestWorker_SeenBoundedByWindow(t *testing.T) {
	w, ch := newTestWorker(Cursor{})
	w.client, w.lookback, w.maxSeen = storeOf(40), 3*time.Second, 1000

	go func() {
		for range ch {
		}
	}()

	if err := w.processRequest(context.Background()); err != nil {
		t.Fatal(err)
	}

	if n := w.seen.len(); n == 0 || n > 4 {
		t.Fatalf("the dedup set holds %d points for a 3s window of points 1s apart, want at most 4", n)
	}
}

// After a restart the records read before the re-scan completes keep the old
// floor, and re-scan records move it to min(their time, newest - lookback).
func TestPosition_FloorMovesOnlyInRescan(t *testing.T) {
	w, _ := newTestWorker(Cursor{Time: secs(10), Floor: secs(0)})
	w.client, w.lookback, w.resume = storeOf(21), 5*time.Second, true
	ch := make(chan opencdc.Record, 64)
	w.ch = ch

	if err := w.processRequest(context.Background()); err != nil {
		t.Fatal(err)
	}

	close(ch)

	var floors []string
	for r := range ch {
		c, err := ParseSDKPosition(r.Position)
		if err != nil {
			t.Fatal(err)
		}

		floors = append(floors, c.Cursors["m"].Floor.Format("05"))
	}

	// 10..20 first (floor 00), then the re-scan of 00..10 (floor = time; 10
	// again, as the position names no point done at it).
	want := "00 00 00 00 00 00 00 00 00 00 00 00 01 02 03 04 05 06 07 08 09 10"
	if got := strings.Join(floors, " "); got != want {
		t.Fatalf("floors %s, want %s", got, want)
	}

	if !w.cursor.Floor.Equal(secs(15)) {
		t.Fatalf("floor after the poll %s, want 00:00:15", w.cursor.Floor.Format(time.TimeOnly))
	}
}

// restartReading starts a worker from c, takes n records, and stops it: a
// restart as frequent as a pipeline that crashes after every n records.
func restartReading(t *testing.T, store *storeClient, c Cursor, lookback time.Duration, n int) []opencdc.Record {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w, _ := newTestWorker(c)
	w.client, w.lookback, w.resume = store, lookback, !c.Time.IsZero()
	w.ch = make(chan opencdc.Record)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = w.processRequest(ctx)
	}()

	var out []opencdc.Record
	for len(out) < n {
		select {
		case r := <-w.ch:
			out = append(out, r)
		case <-done:
			cancel()

			return out
		}
	}

	cancel()
	<-done

	return out
}

// With a 5m window and a restart after every 2 records, the source still
// reaches every point: each restart reads the points newer than its position
// before re-scanning the window.
func TestPosition_FrequentRestartsMakeProgress(t *testing.T) {
	store := storeOf(40)
	seen := map[string]bool{}

	var c Cursor

	for i := 0; i < 40 && len(seen) < 40; i++ {
		recs := restartReading(t, store, c, 5*time.Minute, 2)
		for _, r := range recs {
			seen[r.Metadata["timestamp"]] = true
		}

		if len(recs) == 0 {
			break
		}

		p, err := ParseSDKPosition(recs[len(recs)-1].Position)
		if err != nil {
			t.Fatal(err)
		}

		c = p.Cursors["m"].clone()
	}

	if len(seen) != 40 {
		t.Fatalf("reached %d of 40 points with a restart every 2 records", len(seen))
	}
}

// A point written late, inside the window, after the record the position
// comes from and before a crash, is delivered after the restart.
func TestPosition_LateWriteBeforeCrashDelivered(t *testing.T) {
	store := storeOf(10)
	first := restartReading(t, store, Cursor{}, 5*time.Minute, 10)

	p, err := ParseSDKPosition(first[9].Position)
	if err != nil {
		t.Fatal(err)
	}

	late := secs(9).Add(-2 * time.Minute) // 00:00:09 - 2m: before every point, inside the window
	store.points = append([]time.Time{late}, store.points...)

	for _, r := range restartReading(t, store, p.Cursors["m"].clone(), 5*time.Minute, 100) {
		if r.Metadata["timestamp"] == late.Format(time.RFC3339Nano) {
			return
		}
	}

	t.Fatal("the late point written before the crash was not delivered after the restart")
}

func drain(ch chan opencdc.Record) []string {
	var out []string

	for {
		select {
		case r := <-ch:
			out = append(out, r.Metadata["timestamp"])
		default:
			return out
		}
	}
}

// A point stamped more than clockSkew after this host's time stops the poll
// with a code before any record is emitted: its time would move the floor
// past every point written later.
func TestWorker_FuturePointRefused(t *testing.T) {
	store := storeOf(5)
	store.points = append(store.points, secs(10).Add(2*time.Minute))

	w, ch := newTestWorker(Cursor{})
	w.client, w.lookback, w.clock = store, 5*time.Second, func() time.Time { return secs(10) }

	err := w.processRequest(context.Background())
	if !errors.Is(err, ErrPointInFuture) || len(ch) != 0 {
		t.Fatalf("got %v after %d records, want %v before any", err, len(ch), ErrPointInFuture)
	}

	if !w.cursor.Floor.IsZero() || !w.cursor.Time.IsZero() {
		t.Fatalf("the refused poll moved the cursor: %+v", w.cursor)
	}
}

// A future point the newest-point query did not report (InfluxDB's clock
// ahead of this host's) is refused when the read reaches it, not emitted.
func TestWorker_FuturePointInResultsRefused(t *testing.T) {
	store := storeOf(3)
	store.points = append(store.points, secs(10).Add(2*time.Minute))
	store.newest, store.ignoreStop = secs(2), true

	w, ch := newTestWorker(Cursor{})
	w.client, w.clock = store, func() time.Time { return secs(10) }

	err := w.processRequest(context.Background())
	if !errors.Is(err, ErrPointInFuture) {
		t.Fatalf("got %v, want %v", err, ErrPointInFuture)
	}

	if got := drain(ch); len(got) != 3 {
		t.Fatalf("emitted %v, want the 3 points before the future one", got)
	}
}

// A point within clockSkew ahead is read, and does not hide a point written
// later at a normal time: the floor counts it as no later than now.
func TestWorker_SkewedPointDoesNotHideLaterPoints(t *testing.T) {
	store := &storeClient{points: []time.Time{secs(90), secs(150)}} // 150: 50s ahead, within the 1m skew

	w, ch := newTestWorker(Cursor{})
	w.client, w.lookback, w.clock = store, 10*time.Second, func() time.Time { return secs(100) }

	if err := w.processRequest(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The point 50s ahead is not read until this host's clock reaches it.
	if got := drain(ch); len(got) != 1 {
		t.Fatalf("first poll emitted %v, want the point at 00:01:30", got)
	}

	// Written now, 5s before now: within lookback of the newest real point.
	store.points = []time.Time{secs(90), secs(95), secs(150)}

	if err := w.processRequest(context.Background()); err != nil {
		t.Fatal(err)
	}

	if got := drain(ch); len(got) != 1 || got[0] != secs(95).Format(time.RFC3339Nano) {
		t.Fatalf("second poll emitted %v, want the point at 00:01:35", got)
	}
}

// TestWorker_ClockCasesLoseNothing is the regression test for points lost
// when InfluxDB's clock is behind this host's: a query without a stop ended at
// the server's now() while the floor moved to this host's now - lookback, past
// the points between the two. A writer stamps a point with this host's clock
// every 100ms, in time order, and the worker polls every dt, with and without
// a restart from the last record's position every 5 polls; every point must
// arrive, in all four clock cases of the review.
func TestWorker_ClockCasesLoseNothing(t *testing.T) {
	const tick = 50 * time.Millisecond

	for _, tc := range []struct {
		name               string
		skew, lookback, dt time.Duration // skew: host minus server
	}{
		{"host 1.5s ahead, lookback 1s, poll 2s", 1500 * time.Millisecond, time.Second, 2 * time.Second},
		{"host 3s ahead, lookback 1s, poll 100ms", 3 * time.Second, time.Second, 100 * time.Millisecond},
		{"host 500ms ahead, lookback 0, poll 100ms", 500 * time.Millisecond, 0, 100 * time.Millisecond},
		{"host 3s behind, lookback 1s, poll 100ms", -3 * time.Second, time.Second, 100 * time.Millisecond},
	} {
		for _, restarts := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, restarts %v", tc.name, restarts), func(t *testing.T) {
				host := secs(0)
				store := &storeClient{serverNow: func() time.Time { return host.Add(-tc.skew) }}
				got := map[string]bool{}

				var (
					w     *Worker
					last  opencdc.Position
					polls int
				)

				start := func() {
					c := Cursor{}
					if last != nil {
						p, err := ParseSDKPosition(last)
						if err != nil {
							t.Fatal(err)
						}

						c = p.Cursors["m"].clone()
					}

					w, _ = newTestWorker(c)
					w.ch = make(chan opencdc.Record, 1000)
					w.client, w.lookback, w.resume = store, tc.lookback, !c.Time.IsZero()
					w.clock = func() time.Time { return host }
				}
				start()

				for i := 0; i < 120+200; i++ {
					if i < 120 && i%2 == 0 {
						store.points = append(store.points, host)
					}

					host = host.Add(tick)

					if i%int(tc.dt/tick) != 0 {
						continue
					}

					if err := w.processRequest(context.Background()); err != nil {
						t.Fatalf("poll at %s: %v", host.Format(time.TimeOnly), err)
					}

					for {
						select {
						case r := <-w.ch:
							got[r.Metadata["timestamp"]] = true
							last = r.Position

							continue
						default:
						}

						break
					}

					if polls++; restarts && polls%5 == 0 {
						start()
					}
				}

				if len(got) != 60 {
					t.Fatalf("delivered %d of 60 points written in time order", len(got))
				}
			})
		}
	}
}

// If this host's clock steps back behind the floor, the poll reads nothing
// and does not fail: Flux refuses an empty range with an uncoded error.
func TestWorker_HostClockStepsBack(t *testing.T) {
	store := storeOf(10)

	w, _ := newTestWorker(Cursor{Time: secs(9), Floor: secs(9)})
	w.client, w.clock = store, func() time.Time { return secs(5) }

	if err := w.processRequest(context.Background()); err != nil {
		t.Fatalf("a poll after the clock stepped back: %v", err)
	}
}

// The dedup set is pruned once per poll: points that left the window are
// dropped at the next re-scan's start.
func TestWorker_SeenPrunedEachPoll(t *testing.T) {
	store := storeOf(40)
	host := secs(40)

	w, _ := newTestWorker(Cursor{})
	ch := make(chan opencdc.Record, 100)
	w.ch = ch
	w.client, w.lookback, w.clock = store, 3*time.Second, func() time.Time { return host }

	poll := func() {
		t.Helper()

		if err := w.processRequest(context.Background()); err != nil {
			t.Fatal(err)
		}

		drain(ch)
	}

	poll() // holds 36..39

	for i := 40; i < 50; i++ {
		store.points = append(store.points, secs(i))
	}

	host = secs(50)
	poll() // adds 46..49

	host = secs(51)
	poll() // prunes before 46

	if n := w.seen.len(); n != 4 {
		t.Fatalf("the dedup set holds %d points after three polls, want 4 (00:46 to 00:49)", n)
	}
}
