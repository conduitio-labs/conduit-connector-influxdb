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
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb"
	"github.com/conduitio/conduit-commons/opencdc"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

// TestSource_ServerClockBehindLosesNothing is the review's repro on a real
// InfluxDB: this host's clock runs 1.5s ahead of the server's, a writer
// stamps 60 points with this host's clock, in time order, 100ms apart, and
// the worker polls every 2s with a 1s lookback. Before the passes were bounded
// by this host's now, 14 of 60 were skipped with no error.
func TestSource_ServerClockBehindLosesNothing(t *testing.T) {
	const skew = 1500 * time.Millisecond

	m := fmt.Sprintf("clock_%d", time.Now().UnixNano())
	host := func() time.Time { return time.Now().Add(skew) }

	client, err := influxdb.NewClient("http://localhost:8086", "my-super-secret-auth-token")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	writer := influxdb2.NewClient("http://localhost:8086", "my-super-secret-auth-token")
	defer writer.Close()

	w := &Worker{
		client: client, organization: "conduit", bucket: "conduit_test", measurement: m, keyField: "host",
		done: map[string]struct{}{}, ch: make(chan opencdc.Record, 1000), position: NewPosition(),
		wg: &sync.WaitGroup{}, maxPerTimestamp: 1000, seen: newSeenSet(), maxSeen: 100000,
		lookback: time.Second, clockSkew: time.Minute, clock: host,
	}

	ctx := context.Background()
	done := make(chan struct{})

	go func() {
		defer close(done)

		for i := 0; i < 60; i++ {
			p := write.NewPoint(m, map[string]string{"host": "a"}, map[string]any{"f": float64(i)}, host())
			if err := writer.WriteAPIBlocking("conduit", "conduit_test").WritePoint(ctx, p); err != nil {
				t.Error(err)

				return
			}

			time.Sleep(100 * time.Millisecond)
		}
	}()

	got := map[string]bool{}
	deadline := time.Now().Add(20 * time.Second)

	for time.Now().Before(deadline) && len(got) < 60 {
		time.Sleep(2 * time.Second)

		if err := w.processRequest(ctx); err != nil {
			t.Fatal(err)
		}

		for len(w.ch) > 0 {
			got[(<-w.ch).Metadata["timestamp"]] = true
		}
	}

	<-done

	if len(got) != 60 {
		t.Fatalf("delivered %d of 60 points written in time order, with this host 1.5s ahead of InfluxDB", len(got))
	}
}
