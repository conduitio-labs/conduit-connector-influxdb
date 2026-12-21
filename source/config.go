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
	"time"

	"github.com/conduitio-labs/conduit-connector-influxdb/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Config struct {
	sdk.DefaultSourceMiddleware
	config.Config
	// Measurement typically tracks one kind of metric over time similar to a table.
	// Here we have measurement and its unique key field in map.
	Measurements map[string]string `json:"measurements" validate:"required"`
	// This period is used by workers to poll for new data at regular intervals.
	PollingPeriod time.Duration `json:"pollingPeriod" default:"5s"`
	// The number of times a measurement's query is retried, one pollingPeriod
	// apart, after it fails. The count resets after a successful poll. When
	// the retries are used up, the source stops the pipeline with
	// influxdb.source.polling_stopped. With the default 0, the first failed
	// query stops the pipeline.
	Retries int `json:"retries" default:"0"`
	// The most points of one measurement the source accepts at exactly the
	// same timestamp. The position carries the identity of every point
	// emitted at the newest timestamp, so each record's position grows with
	// it: about 35 bytes per point. Past the cap the source stops with
	// influxdb.source.cursor_too_large instead of growing without bound.
	MaxPointsPerTimestamp int `json:"cursor.maxPointsPerTimestamp" default:"1000" validate:"gt=0"`
	// How far behind the newest point in InfluxDB a point may be written late.
	// Every poll re-scans from the newest point at the previous poll minus
	// this, so such a point is still read. A point written later than this
	// behind the newest point may never be read (see ordering.guarantee). A longer lookback covers later writes;
	// it costs re-read work on every poll and memory for the points of one
	// window (see lookback.maxPoints), not position size.
	Lookback time.Duration `json:"lookback" default:"5m"`
	// The most points of one measurement the source keeps in memory for one
	// lookback window. Past it the source stops with
	// influxdb.source.lookback_window_too_large: shorten lookback, or split
	// the data across more measurements.
	LookbackMaxPoints int `json:"lookback.maxPoints" default:"200000"`
	// Declares how points reach InfluxDB relative to the source:
	// within-lookback means every point is written no later than lookback
	// behind the newest point of its measurement already in InfluxDB. A point
	// written later than that may never be read. Required.
	OrderingGuarantee string `json:"ordering.guarantee" validate:"required,inclusion=within-lookback"`
	// How far after this host's time a point's timestamp may be. A point
	// stamped later stops the source with influxdb.source.point_in_future: its
	// time would hide points written later at normal times. A point within it
	// is read, but counts as no later than now for the re-scan floor.
	ClockSkew time.Duration `json:"clockSkew" default:"1m"`
}

// GuaranteeWithinLookback is the only ordering guarantee the source accepts.
const GuaranteeWithinLookback = "within-lookback"
