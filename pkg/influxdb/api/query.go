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

package api

import (
	"time"

	api "github.com/influxdata/influxdb-client-go/v2/api"
)

type QueryRequest struct {
	Organization string
	Bucket       string
	Measurement  string
	// After is the inclusive start of the range.
	After time.Time
	// Before is the exclusive end of the range; zero means now.
	Before time.Time
}

type QueryResponse struct {
	Result *api.QueryTableResult
}
