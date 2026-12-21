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

package influxdb

import (
	"context"
	"time"

	influxdbapi "github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb/api"
	"github.com/influxdata/influxdb-client-go/v2/api"
)

type Client interface {
	Query(ctx context.Context, request *influxdbapi.QueryRequest) (*influxdbapi.QueryResponse, error)
	// Newest returns the time of the newest point of a measurement, and
	// false when it has no points.
	Newest(ctx context.Context, org, bucket, measurement string) (time.Time, bool, error)
	WriteAPI(org, bucket string) api.WriteAPIBlocking
	Close()
}
