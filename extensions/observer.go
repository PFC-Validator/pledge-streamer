// Package extensions hosts read-only WebAssembly observers. Only the
// caller supplies data. No network, wallet, database or filesystem imports.
package extensions

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

type Observer struct {
	runtime wazero.Runtime
	module  wazero.CompiledModule
}

const (
	maxCode   = 8 << 20
	maxInput  = 8 << 20
	maxOutput = 32 << 10
)

func digest(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func NewObserver(ctx context.Context, path, sha256 string) (*Observer, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	code, err := io.ReadAll(io.LimitReader(f, maxCode+1))
	if err != nil {
		return nil, err
	}
	if len(code) > maxCode || !strings.EqualFold(digest(code), sha256) {
		return nil, errors.New("program exceeds 8 MiB or SHA-256 mismatch")
	}
	// No ambient host capabilities. Every invocation gets a
	// fresh instance and can only return a bounded slice from its own memory.
	rt := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfigInterpreter().WithMemoryLimitPages(1024).WithCloseOnContextDone(true))
	mod, err := rt.CompileModule(ctx, code)
	if err != nil {
		rt.Close(ctx)
		return nil, err
	}
	alloc, decide := mod.ExportedFunctions()["allocate"], mod.ExportedFunctions()["decide"]
	i32, i64 := api.ValueTypeI32, api.ValueTypeI64
	if len(mod.ImportedFunctions()) != 0 {
		if err := installGoABI(ctx, rt, mod); err != nil {
			rt.Close(ctx)
			return nil, err
		}
	}
	if len(mod.ImportedMemories()) != 0 || mod.ExportedMemories()["memory"] == nil ||
		alloc == nil || !bytes.Equal(alloc.ParamTypes(), []byte{i32}) || !bytes.Equal(alloc.ResultTypes(), []byte{i32}) ||
		decide == nil || !bytes.Equal(decide.ParamTypes(), []byte{i32, i32}) || !bytes.Equal(decide.ResultTypes(), []byte{i64}) {
		rt.Close(ctx)
		return nil, errors.New("invalid program ABI or imported capabilities")
	}
	return &Observer{runtime: rt, module: mod}, nil
}

func (s *Observer) Close(ctx context.Context) error { return s.runtime.Close(ctx) }

// Eval returns a detached copy. The role-specific host validates its schema.
func (s *Observer) Eval(ctx context.Context, input []byte) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	return s.Run(ctx, input)
}

// Run uses the caller's deadline for the original program runtime.
func (s *Observer) Run(ctx context.Context, input []byte) (json.RawMessage, error) {
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("missing Wasm deadline")
	}
	if len(input) > maxInput {
		return nil, errors.New("program input exceeds 8 MiB")
	}

	m, err := s.runtime.InstantiateModule(ctx, s.module, wazero.NewModuleConfig().WithName("").WithStartFunctions("_initialize"))
	if err != nil {
		return nil, err
	}
	defer m.Close(ctx)
	size := uint64(len(input))
	ptr, err := m.ExportedFunction("allocate").Call(ctx, size)
	if err != nil {
		return nil, err
	}
	if !m.Memory().Write(uint32(ptr[0]), input) {
		return nil, errors.New("program input pointer out of bounds")
	}
	ret, err := m.ExportedFunction("decide").Call(ctx, ptr[0], size)
	if err != nil {
		return nil, err
	}
	n := uint32(ret[0])
	out, ok := m.Memory().Read(uint32(ret[0]>>32), n)
	if !ok || n == 0 || n > maxOutput {
		return nil, errors.New("invalid program output range")
	}

	if !json.Valid(out) || bytes.TrimSpace(out)[0] != '{' {
		return nil, errors.New("expected JSON object")
	}
	return bytes.Clone(out), nil
}
