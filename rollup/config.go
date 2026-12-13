// Package rollup projects ordered committed blocks into local summaries.
// Modules receive JSON only. Their only durable effects are state and receipts.
package rollup

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"unicode/utf8"
)

const (
	maxManifest = 64 << 10
	maxInput    = 8 << 20
	maxOutput   = 32 << 10
	maxSummary  = 16 << 10
)

type Module struct {
	Name         string `json:"name"`
	Version      int32  `json:"version"`
	Path         string `json:"path"`
	SHA256       string `json:"sha256"`
	StartHeight  int64  `json:"start_height"`
	StoreProfile string `json:"store_profile,omitempty"`
}

var (
	validName    = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
	validHash    = regexp.MustCompile(`^[0-9a-f]{64}$`)
	validProfile = regexp.MustCompile(`^v1-[0-9a-f]{64}$`)
)

// encoding/json normally accepts repeated fields and case-insensitive
// struct keys. Reject both at the manifest and guest output boundaries.
func strictObject(data []byte, keys ...string) (map[string]json.RawMessage, error) {
	if !utf8.Valid(data) || !json.Valid(data) {
		return nil, errors.New("invalid JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := checkValue(dec, 0); err != nil {
		return nil, err
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return nil, errors.New("expected a JSON object")
	}
	allowed := make(map[string]bool)
	for _, key := range keys {
		allowed[key] = true
	}
	for k := range obj {
		if !allowed[k] {
			return nil, errors.New("unknown JSON field")
		}
	}
	return obj, nil
}

func checkValue(d *json.Decoder, depth int) error {
	if depth > 64 {
		return errors.New("JSON nesting limit exceeded")
	}
	tok, err := d.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	seen := map[string]bool{}
	for d.More() {
		if delim == '{' {
			k, err := d.Token()
			if err != nil {
				return err
			}
			key, ok := k.(string)
			if !ok || seen[key] {
				return errors.New("invalid or repeated JSON key")
			}
			seen[key] = true
		}
		if err := checkValue(d, depth+1); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}

func Load(path string) ([]Module, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	meta, err := f.Stat()
	if err != nil || !meta.Mode().IsRegular() {
		return nil, errors.New("manifest must be a regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxManifest+1))
	if err != nil || len(raw) > maxManifest {
		return nil, errors.New("invalid or oversized manifest")
	}
	top, err := strictObject(raw, "schema", "modules")
	if err != nil {
		return nil, err
	}
	var entries []json.RawMessage
	if string(top["schema"]) != "1" || json.Unmarshal(top["modules"], &entries) != nil || len(entries) == 0 || len(entries) > 8 {
		return nil, errors.New("expected aggregator schema 1 with 1 to 8 modules")
	}
	modules := make([]Module, len(entries))
	seen := make(map[string]bool)
	for i, e := range entries {
		obj, err := strictObject(e, "name", "version", "path", "sha256", "start_height", "store_profile")
		if err != nil {
			return nil, fmt.Errorf("module %d: %w", i, err)
		}
		var m Module
		if json.Unmarshal(e, &m) != nil || !validName.MatchString(m.Name) || m.Version < 1 || m.Path == "" || !validHash.MatchString(m.SHA256) || m.StartHeight < 1 || m.StartHeight >= math.MaxInt64 || obj["store_profile"] != nil && !validProfile.MatchString(m.StoreProfile) {
			return nil, fmt.Errorf("invalid aggregator module %d", i)
		}
		key := fmt.Sprintf("%s/%d", m.Name, m.Version)
		if seen[key] {
			return nil, fmt.Errorf("duplicate aggregator %s", key)
		}
		seen[key] = true
		if !filepath.IsAbs(m.Path) {
			if !filepath.IsLocal(m.Path) {
				return nil, errors.New("relative module path must stay inside manifest directory")
			}
			m.Path = filepath.Join(filepath.Dir(path), m.Path)
		}
		modules[i] = m
	}
	return modules, nil
}

func decision(raw []byte) (state, summary json.RawMessage, err error) {
	if len(raw) > maxOutput {
		return nil, nil, errors.New("oversized aggregator output")
	}
	obj, err := strictObject(raw, "state", "summary")
	if err != nil {
		return nil, nil, err
	}
	state, summary = obj["state"], obj["summary"]
	if len(state) == 0 || len(summary) > maxSummary || summary != nil && summary[0] != '{' {
		return nil, nil, errors.New("expected state and optional summary object up to 16 KiB")
	}
	return state, summary, nil
}
