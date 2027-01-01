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

import (
	"os"
	"strings"
	"testing"
)

func TestBenchmarkBaselineContainsStatisticalSamples(t *testing.T) {
	data, err := os.ReadFile("baseline/baseline.txt")
	if err != nil {
		t.Fatalf("read baseline: %v", err)
	}

	counts := make(map[string]int)
	for line := range strings.Lines(string(data)) {
		fields := strings.Fields(line)
		if len(fields) >= 4 && fields[3] == "ns/op" {
			counts[fields[0]]++
		}
	}

	for _, target := range []string{
		"BenchmarkE2EDisruptor/blocking_1p_1c",
		"BenchmarkRingBufferMatrix/ring_1024/small_value",
		"BenchmarkRingBufferMatrix/ring_65536/padded_value",
		"BenchmarkRingBufferMatrix/ring_1048576/pointer_adapter",
	} {
		// Go omits the CPU suffix for GOMAXPROCS=1.
		for _, suffix := range []string{"", "-2", "-4", "-8"} {
			name := target + suffix
			if counts[name] < 10 {
				t.Errorf("%s samples = %d, want at least 10", name, counts[name])
			}
		}
	}
}
