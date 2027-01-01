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

package expression

import (
	"math"
	"testing"

	"github.com/photowey/disruptor.go/pkg/runtimevars"
)

func TestComparisonAndShortCircuitBoundaries(t *testing.T) {
	values := map[string]any{
		"negative": int64(-1),
		"unsigned": uint64(math.MaxUint64),
		"nan":      math.NaN(),
	}
	request := Request{
		Variables: runtimevars.VariablesFunc(func(path string) (any, bool) {
			value, ok := values[path]
			return value, ok
		}),
	}

	compiler := NewCompiler()
	for source, want := range map[Expression]bool{
		`${negative} < ${unsigned}`:  true,
		`${unsigned} <= ${negative}`: false,
		`${nan} == ${nan}`:           false,
		`${nan} != ${nan}`:           true,
		`${nan} < 0.0`:               false,
		`false && ${missing}`:        false,
		`true || ${missing}`:         true,
	} {
		compiled, err := compiler.Compile(source)
		if err != nil {
			t.Fatalf("compile %q: %v", source, err)
		}
		got, err := compiled.EvaluateBool(request)
		if err != nil || got != want {
			t.Errorf("%q = %v, %v, want %v", source, got, err, want)
		}
	}
}
