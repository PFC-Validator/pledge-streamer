package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDiscover(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{".pending-123", "phoenix-1-000000000002.json.gz", "phoenix-1-000000000003.json.gz", "phoenix-1-000000000001.json.gz", "other.json.gz"} {
		if e := os.WriteFile(filepath.Join(dir, name), nil, 0600); e != nil {
			t.Fatal(e)
		}
	}
	paths, err := discover(dir, 2, 1)
	if err != nil || len(paths) != 2 || filepath.Base(paths[0]) != "phoenix-1-000000000002.json.gz" {
		t.Fatal(paths, err)
	}
	if e := os.Mkdir(filepath.Join(dir, "repaired"), 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(dir, "repaired", filepath.Base(paths[0])), nil, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e := discover(dir, 2, 1); e == nil {
		t.Fatal("corrupt repair accepted")
	}
}
