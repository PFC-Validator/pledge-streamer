//go:build !race

package extensions

import "time"

// EvaluationTimeout bounds a single Wasm invocation.
const EvaluationTimeout = 250 * time.Millisecond
