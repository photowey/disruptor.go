// Copyright © 2026-present The Disruptor.go Authors. All rights reserved.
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

package benchmarks

import "testing"

func TestLatencySamplesCoverRun(t *testing.T) {
	for _, iterations := range []int{1, 4096, 4097, 8191, 1_000_000} {
		step := int(latencySampleEvery(iterations))
		if step < 1 || (step-1)*latencySampleLimit >= iterations {
			t.Fatalf("%d iterations, expected the smallest fitting stride, got %d", iterations, step)
		}
		count := 1 + (iterations-1)/step
		if count > latencySampleLimit || (count-1)*step < iterations-step {
			t.Fatalf("%d iterations, stride %d yields %d samples", iterations, step, count)
		}
	}
}
