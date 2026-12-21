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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb/api"
	"github.com/conduitio/conduit-commons/opencdc"
	influxapi "github.com/influxdata/influxdb-client-go/v2/api"
)

// fakeClient fails the first failures queries, then returns empty results.
type fakeClient struct {
	failures int32
	calls    atomic.Int32
}

func (f *fakeClient) Query(context.Context, *api.QueryRequest) (*api.QueryResponse, error) {
	if f.calls.Add(1) <= f.failures {
		return nil, errors.New("query failed")
	}

	return &api.QueryResponse{Result: influxapi.NewQueryTableResult(io.NopCloser(strings.NewReader("")))}, nil
}

func (f *fakeClient) Newest(context.Context, string, string, string) (time.Time, bool, error) {
	return time.Time{}, false, nil
}

func (f *fakeClient) WriteAPI(string, string) influxapi.WriteAPIBlocking { return nil }
func (f *fakeClient) Close()                                             {}

func runWorker(ctx context.Context, f *fakeClient, retries int) chan error {
	errCh := make(chan error, 1)
	wg := &sync.WaitGroup{}
	wg.Add(1)
	NewWorker(ctx, f, "o", "b", "m", Cursor{}, "k", time.Millisecond, wg, make(chan opencdc.Record, 1), errCh,
		NewPosition(), retries, 1000, 0, 1000, time.Minute)

	return errCh
}

// With retries 2, three failed queries in a row stop the worker after
// exactly three calls, reported as ErrPollingStopped.
func TestWorker_RetriesExhausted(t *testing.T) {
	f := &fakeClient{failures: 100}

	select {
	case err := <-runWorker(context.Background(), f, 2):
		if !errors.Is(err, ErrPollingStopped) {
			t.Fatalf("got %v, want %v", err, ErrPollingStopped)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the worker did not stop")
	}

	if n := f.calls.Load(); n != 3 {
		t.Fatalf("%d queries, want 3 (1 + 2 retries)", n)
	}
}

// Two failures and then a successful (empty) poll reset the count: the
// worker keeps polling and reports nothing.
func TestWorker_RetriesResetAfterSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	f := &fakeClient{failures: 2}
	errCh := runWorker(ctx, f, 2)

	time.Sleep(200 * time.Millisecond)

	select {
	case err := <-errCh:
		t.Fatalf("the worker stopped: %v", err)
	default:
	}

	if n := f.calls.Load(); n < 5 {
		t.Fatalf("%d queries, want the worker to keep polling", n)
	}
}

// A stop (context cancelled) during a failing query is not reported as a
// polling failure.
func TestWorker_StopIsNotAFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	f := &fakeClient{failures: 100}

	select {
	case err := <-runWorker(ctx, f, 0):
		t.Fatalf("a stop was reported as %v", err)
	case <-time.After(200 * time.Millisecond):
	}
}
