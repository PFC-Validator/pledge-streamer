package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"

	"github.com/PFC-Validator/pledge-streamer/internal/tla/checkpoint"
)

var filename = regexp.MustCompile(`^phoenix-1-([0-9]{12})\.json\.gz$`)

// The collector publishes immutable files atomically. At most one importer
// runs per incarnation. Verify the most recent file again on every restart.
func discover(dir string, last int64, limit int) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, entry := range entries {
		m := filename.FindStringSubmatch(entry.Name())
		if m == nil {
			continue
		}
		h, _ := strconv.ParseInt(m[1], 10, 64)
		if h < last {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		repair := filepath.Join(dir, "repaired", entry.Name())
		if _, err := os.Stat(repair); err == nil {
			original, e := checkpoint.Read(path)
			if e != nil {
				return nil, e
			}
			fixed, e := checkpoint.Read(repair)
			if e != nil {
				return nil, e
			}
			if len(original.Gaps) == 0 || len(fixed.Gaps) != 0 || fixed.Height != original.Height || fixed.Hash != original.Hash || !fixed.Time.Equal(original.Time) {
				return nil, fmt.Errorf("invalid checkpoint repair at %d", h)
			}
			path = repair
		} else if !os.IsNotExist(err) {
			return nil, err
		}
		paths = append(paths, path)
		if len(paths) >= limit+1 {
			break
		}
	}
	if len(paths) == 0 && last == 0 {
		return nil, fmt.Errorf("no Phoenix checkpoints in directory")
	}
	return paths, nil
}

func readNamed(path string) (checkpoint.Checkpoint, error) {
	s, err := checkpoint.Read(path)
	if err == nil && filepath.Base(path) != fmt.Sprintf("phoenix-1-%012d.json.gz", s.Height) {
		err = fmt.Errorf("checkpoint filename does not match height %d", s.Height)
	}
	return s, err
}
