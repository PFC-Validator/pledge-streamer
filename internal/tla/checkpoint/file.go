package checkpoint

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const maxSize = 64 << 20

func Read(path string) (Checkpoint, error) {
	var s Checkpoint
	file, e := os.Open(path)
	if e != nil {
		return s, e
	}
	defer file.Close()
	gz, e := gzip.NewReader(file)
	if e != nil {
		return s, e
	}
	defer gz.Close()
	raw, e := io.ReadAll(io.LimitReader(gz, maxSize+1))
	if e != nil || len(raw) > maxSize {
		return s, errors.New("invalid or oversized checkpoint")
	}
	if e = json.Unmarshal(raw, &s); e != nil {
		return s, e
	}
	return s, s.Validate()
}
func (s Checkpoint) Save(dir string) (string, error) {
	if e := s.Validate(); e != nil {
		return "", e
	}
	body, e := json.Marshal(s)
	if e != nil {
		return "", e
	}
	if len(body) > maxSize {
		return "", errors.New("checkpoint exceeds size limit")
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		return "", e
	}
	f, e := os.CreateTemp(dir, ".pending-*")
	if e != nil {
		return "", e
	}
	defer os.Remove(f.Name())
	defer f.Close()
	gz := gzip.NewWriter(f)
	if _, e = gz.Write(body); e != nil {
		return "", e
	}
	if e = gz.Close(); e != nil {
		return "", e
	}
	if e = f.Sync(); e != nil {
		return "", e
	}
	path := filepath.Join(dir, fmt.Sprintf("phoenix-1-%012d.json.gz", s.Height))
	if e = os.Link(f.Name(), path); os.IsExist(e) {
		prev, e := Read(path)
		if e != nil {
			return "", e
		}
		b, e := json.Marshal(prev)
		if e != nil || !bytes.Equal(body, b) {
			return "", errors.New("conflicting checkpoint at height")
		}
	} else if e != nil {
		return "", e
	}
	d, e := os.Open(dir)
	if e != nil {
		return "", e
	}
	defer d.Close()
	return path, d.Sync()
}
