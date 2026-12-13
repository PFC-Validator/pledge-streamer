//go:build wasip1

// Compile as a Go Wasm reactor with -buildmode=c-shared.
package main

import (
	"encoding/json"
	"unsafe"
)

var buf, result []byte

//go:wasmexport allocate
func allocate(size uint32) uint32 {
	buf = make([]byte, size)
	return uint32(uintptr(unsafe.Pointer(unsafe.SliceData(buf))))
}

//go:wasmexport decide
func decide(ptr, size uint32) uint64 {
	if uintptr(ptr) != uintptr(unsafe.Pointer(unsafe.SliceData(buf))) || int(size) != len(buf) {
		return 0
	}
	var in input
	if json.Unmarshal(buf, &in) != nil || in.Schema != 1 || in.Height < 1 {
		return 0
	}
	result, _ = json.Marshal(observe(in))
	return uint64(uintptr(unsafe.Pointer(unsafe.SliceData(result))))<<32 | uint64(len(result))
}
func main() {}

type counts struct {
	Blocks int `json:"blocks"`
	OK     int `json:"succeeded"`
	Fail   int `json:"failed"`
}
type input struct {
	Schema  int
	Height  int64
	State   counts
	Results struct {
		Txs []struct{ Code uint32 } `json:"txs_results"`
	} `json:"block_results"`
}

func observe(in input) any {
	c := in.State
	c.Blocks++
	for _, tx := range in.Results.Txs {
		if tx.Code == 0 {
			c.OK++
		} else {
			c.Fail++
		}
	}
	if c.Blocks == 10 {
		return map[string]any{"state": counts{}, "summary": c}
	}
	return map[string]any{"state": c}
}
