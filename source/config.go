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
	// How far back from the newest point it has read the source re-reads on
	// every poll, to catch points written late with an older timestamp. A
	// point written later than this behind the newest point read is never
	// read (see ordering.guarantee). A longer lookback covers later writes
	// and costs a larger query per poll and a larger position: the position
	// holds the identity of every point read within the lookback.
	Lookback time.Duration `json:"lookback" default:"5m"`
	// Required. Declares how points reach InfluxDB relative to the source:
	// "within-lookback" means every point is written no later than lookback
	// behind the newest point of its measurement the source has read. The
	// source refuses to start without it (influxdb.source.ordering_undeclared),
	// because a point written later than that is never read.
	OrderingGuarantee string `json:"ordering.guarantee"`
}

// GuaranteeWithinLookback is the only ordering guarantee the source accepts.
const GuaranteeWithinLookback = "within-lookback"
