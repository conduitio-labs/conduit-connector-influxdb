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
	"testing"
)

// Open refuses to start without ordering.guarantee: within-lookback, before
// anything else, and a negative lookback with its own code.
func TestSource_OrderingUndeclaredRefused(t *testing.T) {
	s := &Source{config: Config{LookbackMaxPoints: 1}}
	if err := s.Open(context.Background(), nil); !errors.Is(err, ErrOrderingUndeclared) {
		t.Fatalf("got %v, want %v", err, ErrOrderingUndeclared)
	}

	s = &Source{config: Config{OrderingGuarantee: GuaranteeWithinLookback, Lookback: -1, LookbackMaxPoints: 1}}
	if err := s.Open(context.Background(), nil); !errors.Is(err, ErrLookbackInvalid) {
		t.Fatalf("got %v, want %v", err, ErrLookbackInvalid)
	}
}
