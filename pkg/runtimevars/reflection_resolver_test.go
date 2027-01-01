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

package runtimevars

import "testing"

func TestReflectionResolverTraversesNestedMapsAndPointers(t *testing.T) {
	type address struct {
		Postcode uint32 `json:"zip"`
	}
	fields := map[string]any{
		"shipping": &address{
			Postcode: 12345,
		},
		"billing": (*address)(nil),
	}
	resolver := NewReflectionResolver[map[string]any]()
	request := ResolveRequest[map[string]any]{
		Event: &fields,
		Path:  "shipping.zip",
	}
	got, found, err := resolver.Resolve(request)
	if err != nil || !found || got != uint64(12345) {
		t.Fatalf("shipping.zip = %v, %v, %v", got, found, err)
	}
	for _, path := range []string{"billing.zip", "missing.zip", "shipping.zip.extra"} {
		request.Path = path
		if _, found, err := resolver.Resolve(request); found || err != nil {
			t.Errorf("%s found = %v, err = %v", path, found, err)
		}
	}
}
