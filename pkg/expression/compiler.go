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

import "fmt"

// CompilerOption configures expression compiler construction.
type CompilerOption func(config *compilerConfig) error

type compilerConfig struct {
	converters     []ValueConverter
	numberAdapters []numberAdapterRegistration
}

// NewCompiler creates the default runtime expression compiler. It panics if
// an option rejects its configuration.
func NewCompiler(
	opts ...CompilerOption,
) Compiler {
	var config compilerConfig
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&config); err != nil {
			panic(err)
		}
	}

	adapters := config.finalizeNumberAdapters()
	return runtimeCompiler{
		converters:     config.converters,
		numberAdapters: adapters,
	}
}

type runtimeCompiler struct {
	converters     []ValueConverter
	numberAdapters []NumberAdapter
}

func (c runtimeCompiler) Compile(
	expression Expression,
) (BoolExpression, error) {
	tokens, err := scanExpression(string(expression))
	if err != nil {
		return nil, err
	}
	parser := runtimeExpressionParser{
		tokens: tokens,
	}
	node, err := parser.parseExpression(1)
	if err != nil {
		return nil, err
	}
	if parser.peek().typ != runtimeTokenEOF {
		return nil, fmt.Errorf(
			"%w: unexpected token %q",
			ErrInvalid,
			parser.peek().lit,
		)
	}

	return compiledExpression{
		root:     node,
		compiler: c,
	}, nil
}
