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
}
