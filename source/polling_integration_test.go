// Copyright © 2025 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"
	"time"

	influxdb "github.com/conduitio-labs/conduit-connector-influxdb"
	"github.com/conduitio-labs/conduit-connector-influxdb/source"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

func openSource(ctx context.Context, t *testing.T, cfg map[string]string) sdk.Source {
	t.Helper()

	return openSourceAt(ctx, t, cfg, nil)
}

func openSourceAt(ctx context.Context, t *testing.T, cfg map[string]string, pos opencdc.Position) sdk.Source {
	t.Helper()

	con := source.NewSource()
	t.Cleanup(func() { _ = con.Teardown(context.Background()) }) //nolint:contextcheck // ctx may be canceled by then

	if err := sdk.Util.ParseConfig(ctx, cfg, con.Config(), influxdb.Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}

	if err := con.Open(ctx, pos); err != nil {
		t.Fatal(err)
	}

	return con
}

func writePoint(t *testing.T, measurement string, value int) {
	t.Helper()

	client := influxdb2.NewClient("http://localhost:8086", "my-super-secret-auth-token")
	defer client.Close()

	point := write.NewPoint(measurement, map[string]string{"tag1": "v"}, map[string]any{"field1": value}, time.Now())
	if err := client.WriteAPIBlocking("conduit", "conduit_test").WritePoint(context.Background(), point); err != nil {
		t.Fatal(err)
	}
}

// TestSource_KeepsPollingAfterFirstPoll is the regression test for the
// source stopping silently after its first poll: every poll returned an
// error (wrapping a nil result error), so with the default retries 0 the
// worker exited and Read waited forever. A point written after the first
// poll must be read.
func TestSource_KeepsPollingAfterFirstPoll(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := fmt.Sprintf("poll_%d", time.Now().UnixNano())
	writePoint(t, m, 1)

	con := openSource(ctx, t, map[string]string{
		"token": "my-super-secret-auth-token", "url": "http://localhost:8086", "org": "conduit",
		"bucket": "conduit_test", "ordering.guarantee": "within-lookback", "measurements." + m: "field1", "pollingPeriod": "200ms",
	})

	readOne := func(what string) {
		rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
		defer rcancel()

		recs, err := con.ReadN(rctx, 1)
		if err != nil || len(recs) != 1 {
			t.Fatalf("%s: got %d records, err %v: the source stopped polling", what, len(recs), err)
		}
	}

	readOne("first point")

	time.Sleep(time.Second) // several polling periods with nothing new
	writePoint(t, m, 2)
	readOne("point written after the first poll")
}

// TestSource_FailedPollingSurfacesError: when the worker gives up (retries
// exhausted), Read returns a coded error instead of waiting forever.
func TestSource_FailedPollingSurfacesError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	con := openSource(ctx, t, map[string]string{
		"token": "wrong-token", "url": "http://localhost:8086", "org": "conduit",
		"bucket": "conduit_test", "ordering.guarantee": "within-lookback", "measurements.m": "field1", "pollingPeriod": "100ms",
	})

	rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
	defer rcancel()

	_, err := con.ReadN(rctx, 1)
	if !errors.Is(err, source.ErrPollingStopped) {
		t.Fatalf("ReadN: %v, want %v", err, source.ErrPollingStopped)
	}
}
