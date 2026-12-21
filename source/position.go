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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/influxdata/influxdb-client-go/v2/api/query"
)

// positionVersion is the version of the serialized position. Version 1 (no
// version field) stored one timestamp per measurement; see ParseSDKPosition.
const positionVersion = 2

// resetRemedy says how to reset a source's position in Conduit. Recreating a
// pipeline with the same ids keeps its position, so "delete and recreate" is
// not a reset.
const resetRemedy = "Reset the source's position. Over the API: stop the pipeline, DELETE the source connector, POST " +
	"it again with the same settings (GET returns them as ***, so supply the token again), then start the pipeline. " +
	"In a YAML pipeline file: give the source connector a new id and start Conduit once with " +
	"--pipelines.allow-position-reset <pipeline-id>."

var (
	// ErrPositionV1Unverifiable is returned by Open for a position written by
	// v0.1.0. That version read a measurement one field (and one
	// series) at a time, so the stored timestamp is the time of the last
	// record emitted, not a point before which every record was emitted:
	// records of other fields or series older than it may never have been
	// read. Resuming from it, even inclusively, can skip them.
	ErrPositionV1Unverifiable = errors.New("influxdb.source.position_v1_unverifiable")
	// ErrPositionUnsupported is returned for a position version this
	// connector does not know (written by a newer version).
	ErrPositionUnsupported = errors.New("influxdb.source.position_unsupported")
	// ErrCursorTooLarge is returned when more points of one measurement than
	// cursor.maxPointsPerTimestamp share one timestamp. The position carries
	// every point emitted at the newest timestamp; past the cap it would grow
	// without bound (and every record carries it), so the source stops.
	ErrCursorTooLarge = errors.New("influxdb.source.cursor_too_large")
	// ErrLookbackWindowTooLarge is returned when one measurement has more
	// points in one lookback window than lookback.maxPoints: the in-memory
	// dedup set would grow past the configured bound.
	ErrLookbackWindowTooLarge = errors.New("influxdb.source.lookback_window_too_large")
	// ErrPointInFuture is returned when a measurement has a point stamped
	// more than clockSkew after this host's time. Its time would move the
	// re-scan floor past points written later at normal times, so the source
	// stops instead of reading on.
	ErrPointInFuture = errors.New("influxdb.source.point_in_future")
	// ErrResultsOutOfOrder is returned when a query returns a record older
	// than one already emitted. The cursor relies on the query's time order;
	// continuing could skip records.
	ErrResultsOutOfOrder = errors.New("influxdb.source.results_out_of_order")
)

// Cursor is a measurement's read position: every record with a time before
// Time has been emitted, and of the records at exactly Time, the ones whose
// identity (field and series, see recordID) is in Done. The query reads from
// Time inclusive and skips those, so a resume delivers every record not
// covered, and nothing covered twice except under at-least-once (the records
// after the last acknowledged one are emitted again).
type Cursor struct {
	Time time.Time `json:"time"`
	Done []string  `json:"done,omitempty"`
	// Floor is where a restart re-scans from to catch late writes. Every
	// point with a time from Floor up to the record that carries this
	// position, that was in InfluxDB when the pass reading it began, has been
	// emitted; a point written later has a time at or after the floor the
	// pass computed from the newest point in InfluxDB (see Worker.pass). Floor
	// only moves forward. Zero means re-scan from the beginning.
	Floor time.Time `json:"floor,omitzero"`
}

func (c Cursor) clone() Cursor {
	return Cursor{Time: c.Time, Done: append([]string(nil), c.Done...), Floor: c.Floor}
}

// Position is the source position: one cursor per measurement. It also
// serializes emission across the measurement workers (see emit), so the
// position a record carries covers exactly the records sent before it.
type Position struct {
	mu      sync.Mutex
	Version int                `json:"version"`
	Cursors map[string]*Cursor `json:"cursors"`
}

// NewPosition initializes a new position when sdk position is nil.
func NewPosition() *Position {
	return &Position{Version: positionVersion, Cursors: make(map[string]*Cursor)}
}

// ParseSDKPosition parses opencdc.Position and returns Position.
func ParseSDKPosition(position opencdc.Position) (*Position, error) {
	if position == nil {
		return NewPosition(), nil
	}

	var probe struct {
		Version      *int                 `json:"version"`
		Measurements map[string]time.Time `json:"measurements"`
	}
	if err := json.Unmarshal(position, &probe); err != nil {
		return nil, fmt.Errorf("unmarshal opencdc.Position into Position: %w", err)
	}

	if probe.Version == nil {
		// Version 1. A measurement with a zero time had read nothing, so it
		// starts from the beginning either way.
		// guard: v1-position-refused tests=TestPosition_V1
		for m, ts := range probe.Measurements {
			if !ts.IsZero() {
				return nil, fmt.Errorf("%w: the position of measurement %q (%s) was written by v0.1.0, which read one field "+
					"at a time; records of other fields older than it may never have been read, so it cannot be resumed "+
					"without risking a skip. "+resetRemedy+" The source then reads the measurement from the beginning "+
					"(records already delivered are delivered again)",
					ErrPositionV1Unverifiable, m, ts.Format(time.RFC3339Nano))
			}
		}

		return NewPosition(), nil
	}

	if *probe.Version != positionVersion {
		return nil, fmt.Errorf("%w: version %d; this connector reads version %d. Use the connector version that wrote it, or: %s",
			ErrPositionUnsupported, *probe.Version, positionVersion, resetRemedy)
	}

	pos := NewPosition()
	if err := json.Unmarshal(position, pos); err != nil {
		return nil, fmt.Errorf("unmarshal opencdc.Position into Position: %w", err)
	}

	if pos.Cursors == nil {
		pos.Cursors = make(map[string]*Cursor)
	}

	return pos, nil
}

// cursor returns a copy of a measurement's cursor (zero if it has none).
func (p *Position) cursor(m string) Cursor {
	p.mu.Lock()
	defer p.mu.Unlock()

	c, ok := p.Cursors[m]
	if !ok {
		return Cursor{}
	}

	return c.clone()
}

// emit sets a measurement's cursor, marshals the whole position and calls
// send with it, holding the lock throughout. Invariant 2: because workers
// emit one at a time, a record's position never includes another
// measurement's record that was not sent before it.
func (p *Position) emit(m string, c Cursor, send func(opencdc.Position) error) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	prev, had := p.Cursors[m]
	cc := c.clone()
	p.Cursors[m] = &cc

	b, err := json.Marshal(p)
	if err == nil {
		err = send(b)
	}

	if err != nil {
		// The record was not sent: the shared position must not cover it,
		// or a later record of another measurement would carry it.
		// guard: unsent-cursor-restored tests=TestPosition_UnsentRecordNotCovered
		if had {
			p.Cursors[m] = prev
		} else {
			delete(p.Cursors, m)
		}

		return fmt.Errorf("emit record: %w", err)
	}

	return nil
}

// systemColumns are the Flux columns that do not identify a series.
var systemColumns = map[string]bool{
	"_start": true, "_stop": true, "_time": true, "_value": true, "_measurement": true, "result": true, "table": true,
}

// recordID identifies a record within its timestamp: its field and every tag
// (series key). Two records at the same time with the same ID are the same
// point. The ID is a hash, so the position stays small whatever the tags.
func recordID(r *query.FluxRecord) string {
	// JSON-encoded [key, value] pairs, sorted by key: unlike joined "k=v"
	// text, two different tag sets cannot encode to the same bytes (tag a =
	// "b=c" against tag "a=b" = "c"), so two points never share an ID.
	keys := make([]string, 0, len(r.Values()))
	for k, v := range r.Values() {
		if !systemColumns[k] && v != nil {
			keys = append(keys, k)
		}
	}

	sort.Strings(keys)

	pairs := make([][2]string, len(keys))
	for i, k := range keys {
		pairs[i] = [2]string{k, fmt.Sprintf("%v", r.Values()[k])}
	}

	b, _ := json.Marshal(pairs) //nolint:errchkjson // a slice of string pairs always encodes

	h := sha256.Sum256(b)

	return hex.EncodeToString(h[:16])
}
