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

package source_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	influxdb "github.com/conduitio-labs/conduit-connector-influxdb"
	"github.com/conduitio-labs/conduit-connector-influxdb/source"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

// writeGrid writes len(hosts) series x len(fields) fields x n timestamps, one
// second apart, and returns every point's ID.
func writeGrid(t *testing.T, m string, hosts, fields []string, n int) map[string]bool {
	t.Helper()

	client := influxdb2.NewClient("http://localhost:8086", "my-super-secret-auth-token")
	defer client.Close()

	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	all := map[string]bool{}

	for i := 0; i < n; i++ {
		ts := base.Add(time.Duration(i) * time.Second)

		for _, h := range hosts {
			values := map[string]any{}
			for j, f := range fields {
				values[f] = float64(i*10 + j)
				all[pointID(h, f, ts.Format(time.RFC3339Nano))] = true
			}

			if err := client.WriteAPIBlocking("conduit", "conduit_test").
				WritePoint(context.Background(), write.NewPoint(m, map[string]string{"host": h}, values, ts)); err != nil {
				t.Fatal(err)
			}
		}
	}

	return all
}

func pointID(host, field, ts string) string { return host + "/" + field + "@" + ts }

func recID(r opencdc.Record) string {
	for f := range r.Payload.After.(opencdc.StructuredData) {
		return pointID(r.Metadata["tag.host"], f, r.Metadata["timestamp"])
	}

	return ""
}

// readFor reads until nothing arrives for quiet.
func readFor(ctx context.Context, t *testing.T, con interface {
	ReadN(context.Context, int) ([]opencdc.Record, error)
}, quiet time.Duration,
) []opencdc.Record {
	t.Helper()

	var out []opencdc.Record

	// Bounded: a source that keeps re-emitting records (a broken cursor)
	// fails here instead of hanging the test.
	deadline := time.Now().Add(30 * time.Second)

	for time.Now().Before(deadline) {
		rctx, cancel := context.WithTimeout(ctx, quiet)
		recs, err := con.ReadN(rctx, 100)
		cancel()

		if err != nil {
			return out
		}

		out = append(out, recs...)
	}

	t.Fatalf("still reading after 30s: %d records, the source keeps emitting", len(out))

	return out
}

// checkResume reads the measurement once, then for every record k restarts
// from k's position (as a pipeline does after acknowledging k) and checks
// that the records after the restart, with records 0..k, cover every point.
// The only repeats allowed are within the lookback window behind k's
// timestamp: with lookback 0 that is k's timestamp alone; with a window, the
// restart re-reads it and re-emits points the position cannot prove emitted
// (at-least-once).
func checkResume(t *testing.T, m string, all map[string]bool, lookback time.Duration) {
	t.Helper()

	cfg := map[string]string{
		"token": "my-super-secret-auth-token", "url": "http://localhost:8086", "org": "conduit",
		"bucket": "conduit_test", "ordering.guarantee": "within-lookback", "measurements." + m: "host", "pollingPeriod": "100ms",
		"lookback": lookback.String(),
		// keep the payload structured so the test can see the field name
		"sdk.schema.extract.payload.enabled": "false", "sdk.schema.extract.key.enabled": "false",
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	first := readFor(ctx1, t, openSource(ctx1, t, cfg), 2*time.Second)
	cancel1()

	if len(first) != len(all) {
		t.Fatalf("first run read %d records, want %d", len(first), len(all))
	}

	for k := range first {
		ctx, cancel := context.WithCancel(context.Background())
		after := readFor(ctx, t, openSourceAt(ctx, t, cfg, first[k].Position), time.Second)
		cancel()

		seen := map[string]bool{}
		for _, r := range first[:k+1] {
			seen[recID(r)] = true
		}

		boundary, err := time.Parse(time.RFC3339Nano, first[k].Metadata["timestamp"])
		if err != nil {
			t.Fatal(err)
		}

		for _, r := range after {
			id := recID(r)
			ts, err := time.Parse(time.RFC3339Nano, r.Metadata["timestamp"])
			if err != nil {
				t.Fatal(err)
			}

			if seen[id] && (ts.After(boundary) || ts.Before(boundary.Add(-lookback))) {
				t.Errorf("restart after record %d: %s delivered again, outside the window [%s - %s, %s]",
					k, id, boundary.Format(time.RFC3339Nano), lookback, boundary.Format(time.RFC3339Nano))
			}

			seen[id] = true
		}

		var missing []string
		for id := range all {
			if !seen[id] {
				missing = append(missing, id)
			}
		}

		if len(missing) > 0 {
			sort.Strings(missing)
			t.Errorf("restart after record %d (%s): never delivered: %s", k, recID(first[k]), strings.Join(missing, ", "))
		}
	}
}

// TestSource_ResumeAfterFirstField is the #26 repro: two fields at three
// timestamps, restarted mid-way. Before the fix the records of the second
// field were never delivered after a restart.
func TestSource_ResumeAfterFirstField(t *testing.T) {
	m := fmt.Sprintf("resume26_%d", time.Now().UnixNano())
	all := writeGrid(t, m, []string{"a"}, []string{"field1", "field2"}, 3)
	checkResume(t, m, all, 0)
	checkResume(t, m, all, 5*time.Minute)
}

// TestSource_ResumeDeliversEveryFieldAndSeries restarts after every record of
// two series x two fields x three timestamps.
func TestSource_ResumeDeliversEveryFieldAndSeries(t *testing.T) {
	m := fmt.Sprintf("resumegrid_%d", time.Now().UnixNano())
	all := writeGrid(t, m, []string{"a", "b"}, []string{"field1", "field2"}, 3)
	checkResume(t, m, all, 0)
	checkResume(t, m, all, 5*time.Minute)
}

// TestSource_StopResumeAcrossMeasurements is the reviewer's repro for the
// shared position: two measurements of 20 points each, read a few records,
// stop, resume from the last record's position, repeat. Before the fix a
// record of one measurement could carry the other's unsent timestamp, and a
// resume after it lost that record (39 of 40 in 2 of 4 runs).
func TestSource_StopResumeAcrossMeasurements(t *testing.T) {
	for run := 0; run < 4; run++ {
		ma := fmt.Sprintf("xa_%d_%d", run, time.Now().UnixNano())
		mb := fmt.Sprintf("xb_%d_%d", run, time.Now().UnixNano())
		all := writeGrid(t, ma, []string{"a"}, []string{"field1"}, 20)
		for id := range writeGrid(t, mb, []string{"b"}, []string{"field1"}, 20) {
			all[id] = true
		}

		cfg := map[string]string{
			"token": "my-super-secret-auth-token", "url": "http://localhost:8086", "org": "conduit",
			"bucket": "conduit_test", "ordering.guarantee": "within-lookback", "measurements." + ma: "host", "measurements." + mb: "host", "pollingPeriod": "50ms",
			// Lookback 0: this test is about the shared position. With a window,
			// a restart re-emits the window first, and rounds of 3 to 6 records
			// would not get past it.
			"lookback":                           "0s",
			"sdk.schema.extract.payload.enabled": "false", "sdk.schema.extract.key.enabled": "false",
		}

		seen := map[string]bool{}
		var pos opencdc.Position

		for round, batch := 0, 3+run; round < 60; round++ {
			ctx, cancel := context.WithCancel(context.Background())
			con := openSourceAt(ctx, t, cfg, pos)

			var got []opencdc.Record
			for len(got) < batch {
				rctx, rcancel := context.WithTimeout(ctx, time.Second)
				recs, err := con.ReadN(rctx, batch-len(got))
				rcancel()

				if err != nil {
					break
				}

				got = append(got, recs...)
			}

			cancel()
			_ = con.Teardown(context.Background())

			if len(got) == 0 {
				break
			}

			for _, r := range got {
				seen[recID(r)] = true
			}

			pos = got[len(got)-1].Position // the last acknowledged record
		}

		var missing []string
		for id := range all {
			if !seen[id] {
				missing = append(missing, id)
			}
		}

		if len(missing) > 0 {
			sort.Strings(missing)
			t.Errorf("run %d: %d of %d points never delivered across stop and resume: %s", run, len(missing), len(all),
				strings.Join(missing, ", "))
		}
	}
}

// TestSource_UpgradeFromV1Position: a position written by v0.1.x
// (`{"measurements":{<m>:<time>}}`, the shape of v0.1.1's Position struct)
// is refused at Open with a code, because it cannot say which fields were
// read; the documented remedy, starting without a position, reads every
// point.
func TestSource_UpgradeFromV1Position(t *testing.T) {
	m := fmt.Sprintf("upgrade_%d", time.Now().UnixNano())
	all := writeGrid(t, m, []string{"a"}, []string{"field1", "field2"}, 3)

	cfg := map[string]string{
		"token": "my-super-secret-auth-token", "url": "http://localhost:8086", "org": "conduit",
		"bucket": "conduit_test", "ordering.guarantee": "within-lookback", "measurements." + m: "host", "pollingPeriod": "100ms",
		"sdk.schema.extract.payload.enabled": "false", "sdk.schema.extract.key.enabled": "false",
	}

	v1 := opencdc.Position(fmt.Sprintf(`{"measurements":{%q:%q}}`, m, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)))

	con := source.NewSource()
	defer func() { _ = con.Teardown(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := sdk.Util.ParseConfig(ctx, cfg, con.Config(), influxdb.Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}

	if err := con.Open(ctx, v1); !errors.Is(err, source.ErrPositionV1Unverifiable) {
		t.Fatalf("Open with a v0.1.x position: %v, want %v", err, source.ErrPositionV1Unverifiable)
	}

	got := readFor(ctx, t, openSource(ctx, t, cfg), 2*time.Second)
	if len(got) != len(all) {
		t.Fatalf("after a reset, read %d records, want %d", len(got), len(all))
	}
}
