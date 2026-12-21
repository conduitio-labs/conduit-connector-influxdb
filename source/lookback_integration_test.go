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
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	influxdb "github.com/conduitio-labs/conduit-connector-influxdb"
	"github.com/conduitio-labs/conduit-connector-influxdb/source"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

func writeAt(t *testing.T, m string, value float64, ts time.Time) {
	t.Helper()

	client := influxdb2.NewClient("http://localhost:8086", "my-super-secret-auth-token")
	defer client.Close()

	p := write.NewPoint(m, map[string]string{"host": "a"}, map[string]any{"field1": value}, ts)
	if err := client.WriteAPIBlocking("conduit", "conduit_test").WritePoint(context.Background(), p); err != nil {
		t.Fatal(err)
	}
}

func lookbackCfg(m, lookback string) map[string]string {
	return map[string]string{
		"token": "my-super-secret-auth-token", "url": "http://localhost:8086", "org": "conduit",
		"bucket": "conduit_test", "ordering.guarantee": "within-lookback", "lookback": lookback,
		"measurements." + m: "host", "pollingPeriod": "100ms",
		"sdk.schema.extract.payload.enabled": "false", "sdk.schema.extract.key.enabled": "false",
	}
}

func times(recs []opencdc.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.Metadata["timestamp"]
	}

	return out
}

// TestSource_LateWriteInWindowDeliveredOnce: a point written late, with a
// timestamp inside the lookback window behind the newest point read, is read
// on a later poll, exactly once, and nothing already read is read again.
func TestSource_LateWriteInWindowDeliveredOnce(t *testing.T) {
	m := fmt.Sprintf("late_%d", time.Now().UnixNano())
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	for i := 0; i < 3; i++ {
		writeAt(t, m, float64(i), base.Add(time.Duration(i)*time.Second))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	con := openSource(ctx, t, lookbackCfg(m, "1m"))
	if got := readFor(ctx, t, con, time.Second); len(got) != 3 {
		t.Fatalf("first read: %v, want 3 points", times(got))
	}

	late := base.Add(1500 * time.Millisecond)
	writeAt(t, m, 99, late)

	got := readFor(ctx, t, con, 2*time.Second) // about 20 polls
	if len(got) != 1 || got[0].Metadata["timestamp"] != late.Format(time.RFC3339Nano) {
		t.Fatalf("after a late write at %s: read %v, want exactly that point once", late.Format(time.RFC3339Nano), times(got))
	}
}

// TestSource_RestartMidWindowLateWrite: stop after the last record, write a
// point late into the window, resume from the last record's position. The
// late point is delivered (at least once). The rest of the window may be
// delivered again: only the points at the position's exact time are proven
// emitted, which at-least-once allows. Nothing is lost.
func TestSource_RestartMidWindowLateWrite(t *testing.T) {
	m := fmt.Sprintf("latert_%d", time.Now().UnixNano())
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	for i := 0; i < 3; i++ {
		writeAt(t, m, float64(i), base.Add(time.Duration(i)*time.Second))
	}

	cfg := lookbackCfg(m, "1m")

	ctx1, cancel1 := context.WithCancel(context.Background())
	first := readFor(ctx1, t, openSource(ctx1, t, cfg), time.Second)
	cancel1()

	if len(first) != 3 {
		t.Fatalf("first run: %v, want 3 points", times(first))
	}

	late := base.Add(500 * time.Millisecond)
	writeAt(t, m, 99, late)

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	got := readFor(ctx2, t, openSourceAt(ctx2, t, cfg, first[2].Position), 2*time.Second)

	count := map[string]int{}
	for _, ts := range times(got) {
		count[ts]++
	}

	if count[late.Format(time.RFC3339Nano)] < 1 {
		t.Fatalf("after a restart and a late write: read %v, the late point is missing", times(got))
	}

	if count[first[2].Metadata["timestamp"]] != 0 {
		t.Fatalf("the point at the position's own time was delivered again: %v", times(got))
	}

	for ts, n := range count {
		if n > 1 {
			t.Fatalf("%s delivered %d times after one restart, want at most once", ts, n)
		}
	}
}

// TestSource_WriteOlderThanWindowNotDelivered: a point written later than
// the lookback window behind the newest point read is outside the declared
// guarantee (ordering.guarantee: within-lookback) and is not read.
func TestSource_WriteOlderThanWindowNotDelivered(t *testing.T) {
	m := fmt.Sprintf("toolate_%d", time.Now().UnixNano())
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	for i := 0; i < 6; i++ {
		writeAt(t, m, float64(i), base.Add(time.Duration(i)*time.Second))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	con := openSource(ctx, t, lookbackCfg(m, "2s"))
	if got := readFor(ctx, t, con, time.Second); len(got) != 6 {
		t.Fatalf("first read: %v, want 6 points", times(got))
	}

	writeAt(t, m, 99, base.Add(time.Second)) // 4s behind the newest point, outside the 2s window

	if got := readFor(ctx, t, con, 2*time.Second); len(got) != 0 {
		t.Fatalf("a write outside the window was read: %v", times(got))
	}
}

// TestSource_PositionSizeConstantUnderBurst: after a burst of 40 points a
// second apart, every record's position holds one point identity (the point
// at the newest time), so its size does not grow with the data rate.
func TestSource_PositionSizeConstantUnderBurst(t *testing.T) {
	m := fmt.Sprintf("burst_%d", time.Now().UnixNano())
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	for i := 0; i < 40; i++ {
		writeAt(t, m, float64(i), base.Add(time.Duration(i)*time.Second))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	got := readFor(ctx, t, openSource(ctx, t, lookbackCfg(m, "5m")), 2*time.Second)
	if len(got) != 40 {
		t.Fatalf("read %d points, want 40", len(got))
	}

	minLen, maxLen := len(got[0].Position), len(got[0].Position)

	for _, r := range got {
		var pos struct {
			Cursors map[string]struct {
				Done []string `json:"done"`
			} `json:"cursors"`
		}

		if err := json.Unmarshal(r.Position, &pos); err != nil {
			t.Fatal(err)
		}

		if n := len(pos.Cursors[m].Done); n != 1 {
			t.Fatalf("a position holds %d point identities, want 1: %s", n, r.Position)
		}

		minLen, maxLen = min(minLen, len(r.Position)), max(maxLen, len(r.Position))
	}

	if maxLen-minLen > 8 { // only the timestamp's text varies
		t.Fatalf("position size ranged from %d to %d bytes over the burst", minLen, maxLen)
	}
}

// The spec marks ordering.guarantee required with one allowed value, so
// configuration refuses a missing or other value before Open.
func TestSource_OrderingGuaranteeRequiredInConfig(t *testing.T) {
	for _, v := range []string{"", "anything-else"} {
		cfg := lookbackCfg("m", "1m")
		if v == "" {
			delete(cfg, "ordering.guarantee")
		} else {
			cfg["ordering.guarantee"] = v
		}

		con := source.NewSource()
		if err := sdk.Util.ParseConfig(context.Background(), cfg, con.Config(),
			influxdb.Connector.NewSpecification().SourceParams); err == nil {
			t.Fatalf("ordering.guarantee %q was accepted", v)
		}
	}
}

// readN reads exactly n records, or fewer if none come for quiet.
func readN(ctx context.Context, t *testing.T, con interface {
	ReadN(context.Context, int) ([]opencdc.Record, error)
}, n int, quiet time.Duration,
) []opencdc.Record {
	t.Helper()

	var out []opencdc.Record

	for len(out) < n {
		rctx, cancel := context.WithTimeout(ctx, quiet)
		recs, err := con.ReadN(rctx, n-len(out))
		cancel()

		if err != nil {
			return out
		}

		out = append(out, recs...)
	}

	return out
}

// TestSource_FrequentRestartsMakeProgress is the livelock repro: 40 points
// inside a 5m window, and a restart after every 2 records. Each restart must
// read the points newer than its position first, so all 40 arrive.
func TestSource_FrequentRestartsMakeProgress(t *testing.T) {
	m := fmt.Sprintf("restarts_%d", time.Now().UnixNano())
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	for i := 0; i < 40; i++ {
		writeAt(t, m, float64(i), base.Add(time.Duration(i)*time.Second))
	}

	cfg := lookbackCfg(m, "5m")
	got := map[string]bool{}

	var pos opencdc.Position

	for restart := 0; restart < 40 && len(got) < 40; restart++ {
		ctx, cancel := context.WithCancel(context.Background())
		con := openSourceAt(ctx, t, cfg, pos)
		recs := readN(ctx, t, con, 2, 2*time.Second)
		cancel()
		_ = con.Teardown(context.Background())

		if len(recs) == 0 {
			break
		}

		for _, ts := range times(recs) {
			got[ts] = true
		}

		pos = recs[len(recs)-1].Position
	}

	if len(got) != 40 {
		t.Fatalf("reached %d of 40 points with a restart every 2 records", len(got))
	}
}

// TestSource_LateWriteBeforeCrashDelivered: read through T, write a point at
// T-2m (inside the 5m window), stop without another poll, restart from T's
// position: the late point is delivered.
func TestSource_LateWriteBeforeCrashDelivered(t *testing.T) {
	m := fmt.Sprintf("latecrash_%d", time.Now().UnixNano())
	base := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	for i := 0; i < 5; i++ {
		writeAt(t, m, float64(i), base.Add(time.Duration(i)*time.Second))
	}

	cfg := lookbackCfg(m, "5m")

	ctx1, cancel1 := context.WithCancel(context.Background())
	con1 := openSource(ctx1, t, cfg)
	first := readN(ctx1, t, con1, 5, 5*time.Second)
	cancel1()
	_ = con1.Teardown(context.Background())

	if len(first) != 5 {
		t.Fatalf("first run: %v, want 5 points", times(first))
	}

	late := base.Add(4 * time.Second).Add(-2 * time.Minute)
	writeAt(t, m, 99, late)

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	for _, ts := range times(readFor(ctx2, t, openSourceAt(ctx2, t, cfg, first[4].Position), 2*time.Second)) {
		if ts == late.Format(time.RFC3339Nano) {
			return
		}
	}

	t.Fatal("the late point written before the crash was not delivered after the restart")
}

// TestSource_FuturePointRefused: a point stamped an hour ahead stops the
// source with influxdb.source.point_in_future instead of moving the floor
// past every point written later.
func TestSource_FuturePointRefused(t *testing.T) {
	m := fmt.Sprintf("future_%d", time.Now().UnixNano())
	writeAt(t, m, 1, time.Now().UTC().Add(-time.Minute))
	writeAt(t, m, 2, time.Now().UTC().Add(time.Hour))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	con := openSource(ctx, t, lookbackCfg(m, "5m"))

	for {
		_, err := con.ReadN(ctx, 10)
		if errors.Is(err, source.ErrPointInFuture) {
			return
		}

		if ctx.Err() != nil {
			t.Fatalf("no %v within 30s (last error %v)", source.ErrPointInFuture, err)
		}
	}
}

// TestSource_SkewedPointDoesNotHideLaterPoints: a point 50s ahead (within
// the default 1m clockSkew) does not hide a point written afterwards at the
// current time, even with a 10s lookback.
func TestSource_SkewedPointDoesNotHideLaterPoints(t *testing.T) {
	m := fmt.Sprintf("skew_%d", time.Now().UnixNano())
	now := time.Now().UTC()
	writeAt(t, m, 1, now.Add(-5*time.Second))
	writeAt(t, m, 2, now.Add(50*time.Second))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	con := openSource(ctx, t, lookbackCfg(m, "10s"))
	first := readFor(ctx, t, con, time.Second)

	later := time.Now().UTC().Add(-time.Second)
	writeAt(t, m, 3, later)

	for _, ts := range append(times(first), times(readFor(ctx, t, con, 2*time.Second))...) {
		if ts == later.Format(time.RFC3339Nano) {
			return
		}
	}

	t.Fatalf("the point written after a skewed point (%s) was not delivered: %v", later.Format(time.RFC3339Nano), times(first))
}
