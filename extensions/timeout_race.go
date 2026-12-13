//go:build race

package extensions

import "time"

// EvaluationTimeout accounts for race instrumentation on the interpreter's
// hot path, including Go reactor initialization on a shared CI runner.
const EvaluationTimeout = 2 * time.Second
