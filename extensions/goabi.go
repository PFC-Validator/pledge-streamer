package extensions

import (
	"context"
	"fmt"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// Go reactors link a small set of WASI symbols even when the program only
// processes JSON. Provide inert substitutes, never the general WASI module.
func installGoABI(ctx context.Context, rt wazero.Runtime, guest wazero.CompiledModule) error {
	const namespace = "wasi_snapshot_preview1"
	const badFD = uint32(8)
	const fault = uint32(21)
	b := rt.NewHostModuleBuilder(namespace)
	empty := func(_ context.Context, m api.Module, count, size uint32) uint32 {
		if !m.Memory().WriteUint32Le(count, 0) || !m.Memory().WriteUint32Le(size, 0) {
			return fault
		}
		return 0
	}
	symbols := map[string]any{
		"args_sizes_get": empty, "environ_sizes_get": empty,
		"args_get":    func(uint32, uint32) uint32 { return 0 },
		"environ_get": func(uint32, uint32) uint32 { return 0 },
		"clock_time_get": func(_ context.Context, m api.Module, _ uint32, _ uint64, ptr uint32) uint32 {
			if !m.Memory().WriteUint64Le(ptr, 1) {
				return fault
			}
			return 0
		},
		"random_get": func(_ context.Context, m api.Module, ptr, n uint32) uint32 {
			buf, ok := m.Memory().Read(ptr, n)
			if !ok || n > 256 {
				return fault
			}
			clear(buf)
			return 0
		},
		"proc_exit":           func(ctx context.Context, m api.Module, code uint32) { _ = m.CloseWithExitCode(ctx, code) },
		"sched_yield":         func() uint32 { return 0 },
		"fd_close":            func(uint32) uint32 { return badFD },
		"fd_prestat_dir_name": func(uint32, uint32, uint32) uint32 { return badFD },
	}
	for _, name := range []string{"fd_fdstat_get", "fd_fdstat_set_flags", "fd_prestat_get"} {
		symbols[name] = func(uint32, uint32) uint32 { return badFD }
	}
	for _, name := range []string{"fd_read", "fd_write", "poll_oneoff"} {
		symbols[name] = func(uint32, uint32, uint32, uint32) uint32 { return badFD }
	}
	for _, f := range guest.ImportedFunctions() {
		mod, name, _ := f.Import()
		if mod != namespace || symbols[name] == nil {
			return fmt.Errorf("unsupported import %s.%s", mod, name)
		}
	}
	for name, fn := range symbols {
		b.NewFunctionBuilder().WithFunc(fn).Export(name)
	}
	_, err := b.Instantiate(ctx)
	return err
}
