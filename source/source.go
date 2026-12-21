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

	"github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

var (
	ErrSourceClosed = fmt.Errorf("error source not opened for reading")
	ErrReadingData  = fmt.Errorf("error reading data")
	// ErrPollingStopped is returned by Read when a measurement's worker gave
	// up (its query kept failing after the configured retries). The source
	// cannot produce that measurement's records any more, so it stops the
	// pipeline instead of waiting forever.
	ErrPollingStopped = errors.New("influxdb.source.polling_stopped")
	// ErrOrderingUndeclared is returned by Open when ordering.guarantee is
	// not within-lookback: a point written later than lookback behind the
	// newest point of its measurement already in InfluxDB may never be read,
	// so the operator must declare it.
	ErrOrderingUndeclared = errors.New("influxdb.source.ordering_undeclared")
	// ErrLookbackInvalid is returned by Open for a negative lookback or a
	// lookback.maxPoints below 1.
	ErrLookbackInvalid = errors.New("influxdb.source.lookback_invalid")
)

type Source struct {
	sdk.UnimplementedSource

	config   Config
	position *Position
	client   influxdb.Client
	ch       chan opencdc.Record
	errCh    chan error
	wg       *sync.WaitGroup
}

func NewSource() sdk.Source {
	// Create Source and wrap it in the default middleware.
	return sdk.SourceWithMiddleware(&Source{})
}

func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

func (s *Source) Open(ctx context.Context, position opencdc.Position) error {
	sdk.Logger(ctx).Info().Msg("Opening an InfluxDB source...")

	// guard: ordering-declared tests=TestSource_OrderingUndeclaredRefused
	if s.config.OrderingGuarantee != GuaranteeWithinLookback {
		return fmt.Errorf("%w: set ordering.guarantee: %s to declare that every point is written no later than "+
			"lookback (%s) behind the newest point already in InfluxDB; a point written later may never be read",
			ErrOrderingUndeclared, GuaranteeWithinLookback, s.config.Lookback)
	}

	if s.config.Lookback < 0 || s.config.LookbackMaxPoints < 1 || s.config.ClockSkew < 0 {
		return fmt.Errorf("%w: lookback and clockSkew must be 0 or more, and lookback.maxPoints 1 or more",
			ErrLookbackInvalid)
	}

	var err error
	s.position, err = ParseSDKPosition(position)
	if err != nil {
		return err
	}

	s.client, err = influxdb.NewClient(s.config.URL, s.config.Token)
	if err != nil {
		return fmt.Errorf("error creating new client: %w", err)
	}

	s.ch = make(chan opencdc.Record, 1)
	s.errCh = make(chan error, len(s.config.Measurements))
	s.wg = &sync.WaitGroup{}

	for m, keyField := range s.config.Measurements {
		s.wg.Add(1)
		cursor := s.position.cursor(m)
		// a new worker for a new measurement
		NewWorker(ctx, s.client, s.config.Org, s.config.Bucket, m, cursor, keyField, s.config.PollingPeriod, s.wg, s.ch, s.errCh, s.position, s.config.Retries, s.config.MaxPointsPerTimestamp,
			s.config.Lookback, s.config.LookbackMaxPoints, s.config.ClockSkew)
	}

	return nil
}

func (s *Source) ReadN(ctx context.Context, n int) ([]opencdc.Record, error) {
	if s == nil || s.ch == nil {
		return nil, ErrSourceClosed
	}

	records := make([]opencdc.Record, 0, n)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	// Invariant 3: a worker that stopped is reported, never waited on
	// silently.
	// guard: polling-stopped-surfaced tests=TestSource_FailedPollingSurfacesError
	case err := <-s.errCh:
		return nil, err
	case r, ok := <-s.ch:
		if !ok {
			return nil, ErrReadingData
		}
		records = append(records, r)
	}

	for len(records) < n {
		select {
		case r, ok := <-s.ch:
			if !ok {
				break
			}
			records = append(records, r)
		default:
			return records, nil
		}
	}

	return records, nil
}

func (s *Source) Ack(ctx context.Context, position opencdc.Position) error {
	// Ack signals to the implementation that the record with the supplied
	// position was successfully processed. This method might be called after
	// the context of Read is already cancelled, since there might be
	// outstanding acks that need to be delivered. When Teardown is called it is
	// guaranteed there won't be any more calls to Ack.
	// Ack can be called concurrently with Read.
	sdk.Logger(ctx).Trace().Str("position", string(position)).Msg("got ack")
	return nil
}

func (s *Source) Teardown(ctx context.Context) error {
	sdk.Logger(ctx).Info().Msg("Tearing down the InfluxDB Source")
	if s != nil {
		if s.wg != nil {
			// wait for goroutines to finish
			s.wg.Wait()
		}
		if s.ch != nil {
			// close the read channel for write
			close(s.ch)
			// reset read channel to nil, to avoid reading buffered records
			s.ch = nil
		}
		if s.client != nil {
			s.client.Close()
		}
	}
	return nil
}
