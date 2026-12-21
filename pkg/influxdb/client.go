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
	"fmt"
	"strconv"
	"strings"
	"time"

	influxdbapi "github.com/conduitio-labs/conduit-connector-influxdb/pkg/influxdb/api"
	"github.com/conduitio/conduit-commons/opencdc"
	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
	"github.com/influxdata/influxdb-client-go/v2/api/query"
)

var ErrNilClient = fmt.Errorf("nil client")

type V2Client struct {
	client influxdb2.Client
}

func NewClient(url, token string) (*V2Client, error) {
	c := influxdb2.NewClient(url, token)
	if c == nil {
		return nil, ErrNilClient
	}
	return &V2Client{client: c}, nil
}

func (c *V2Client) Query(ctx context.Context, request *influxdbapi.QueryRequest) (*influxdbapi.QueryResponse, error) {
	queryAPI := c.client.QueryAPI(request.Organization)
	// From the cursor's time, inclusive, as one table in time order across
	// every field and series. The source's cursor (time plus the points
	// already emitted at that time) depends on this order: grouping by
	// _field read one field at a time, so the stored time could be ahead of
	// records of other fields that were never read (#26).
	rng := "start: " + request.After.Format(time.RFC3339Nano)
	if !request.Before.IsZero() {
		rng += ", stop: " + request.Before.Format(time.RFC3339Nano)
	}

	query := fmt.Sprintf(`from(bucket: %s)
	        |> range(%s)
	        |> filter(fn: (r) => r._measurement == %s)
	        |> group()
	        |> sort(columns: ["_time"])`,
		fluxString(request.Bucket),
		rng,
		fluxString(request.Measurement))

	results, err := queryAPI.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("error quering influx: %w", err)
	}
	return &influxdbapi.QueryResponse{Result: results}, nil
}

// Newest returns the time of the newest point of a measurement: the last
// point of each series, then the newest of those. Unlike Query it reads past
// now, so a point stamped in the future is seen.
func (c *V2Client) Newest(ctx context.Context, org, bucket, measurement string) (time.Time, bool, error) {
	query := fmt.Sprintf(`from(bucket: %s)
	        |> range(start: %s, stop: 2262-01-01T00:00:00Z)
	        |> filter(fn: (r) => r._measurement == %s)
	        |> last()
	        |> group()
	        |> sort(columns: ["_time"], desc: true)
	        |> limit(n: 1)`,
		fluxString(bucket), time.Time{}.Format(time.RFC3339Nano), fluxString(measurement))

	results, err := c.client.QueryAPI(org).Query(ctx, query)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("error querying the newest point: %w", err)
	}
	defer func() { _ = results.Close() }()

	var (
		newest time.Time
		found  bool
	)

	for results.Next() {
		if t := results.Record().Time(); !found || t.After(newest) {
			newest, found = t, true
		}
	}

	if err := results.Err(); err != nil {
		return time.Time{}, false, fmt.Errorf("error reading the newest point: %w", err)
	}

	return newest, found, nil
}

func (c *V2Client) WriteAPI(org, bucket string) api.WriteAPIBlocking {
	return c.client.WriteAPIBlocking(org, bucket)
}

func (c *V2Client) Close() {
	c.client.Close()
}

// fluxString renders s as a Flux string literal: backslash, double quote and
// the interpolation opener ${ are escaped.
func fluxString(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "${", `\${`).Replace(s) + `"`
}

func ParseRecord(record *query.FluxRecord) (opencdc.Metadata, opencdc.StructuredData) {
	metadata := opencdc.Metadata{
		opencdc.MetadataCollection: record.Measurement(),
		"timestamp":                record.Time().Format(time.RFC3339Nano),
	}
	metadata.SetCreatedAt(record.Time())

	payload := opencdc.StructuredData{record.Field(): record.Value()}

	for field, value := range record.Values() {
		if field == "_field" {
			continue
		}
		if strings.Contains(field, "_") || field == "result" || field == "table" {
			switch val := value.(type) {
			case string:
				metadata[field] = val
			case int:
				metadata[field] = strconv.Itoa(val)
			case int64:
				metadata[field] = fmt.Sprintf("%d", val)
			case float64:
				metadata[field] = fmt.Sprintf("%f", val)
			case bool:
				metadata[field] = fmt.Sprintf("%v", val)
			case time.Time:
				metadata[field] = val.String()
			}
		} else {
			val, ok := value.(string)
			if ok {
				metadata[fmt.Sprintf("tag.%s", field)] = val
			}
		}
	}

	return metadata, payload
}
