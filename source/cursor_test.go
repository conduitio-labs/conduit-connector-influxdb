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

// The dedup set is pruned once per poll to the window, oldest first.
func TestWorker_SeenBoundedByWindow(t *testing.T) {
	w, ch := newTestWorker(Cursor{})
	w.lookback, w.maxSeen = 3*time.Second, 1000

	go func() {
		for range ch {
		}
	}()

	var rows []string
	for i := 0; i < 40; i++ {
		rows = append(rows, row(time.Date(2026, 6, 1, 0, 0, i, 0, time.UTC).Format(time.RFC3339Nano), "1", "f1", "a"))
	}

	if err := w.handleResult(context.Background(), response(rows...)); err != nil {
		t.Fatal(err)
	}

	if err := w.handleResult(context.Background(), response()); err != nil { // the next poll prunes
		t.Fatal(err)
	}

	if n := w.seen.len(); n == 0 || n > 4 {
		t.Fatalf("the dedup set holds %d points for a 3s window of points 1s apart, want at most 4", n)
	}
}
