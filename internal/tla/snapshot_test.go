package tla

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const sample = `{"thenNow":{"schemaVersion":1,"as_of":"2026-12-13","builtAt":"2026-12-13T00:00:00Z","now":{"d":"2026-12-13","luna_usd":0.2},"series":[{"d":"2026-12-13"}],"pools":[{"key":"a","now":{"weekly_rewards_usd":1}}]},"current":{"schemaVersion":1,"capturedAt":"2026-12-13T00:00:00Z","counts":{"pools":1},"pools":[{"key":"a","holders_n":1,"total_lp":"100","holders":[{"a":"alice","lp":"50"}]}],"accounts":{}}}`

func TestRejectTLA(t *testing.T) {
	for _, bad := range []string{
		strings.ReplaceAll(sample, "2026-12-13", "9999-01-01"),
		strings.Replace(sample, "schemaVersion\":1", "schemaVersion\":2", 1),
		strings.Replace(sample, "50", "101", 1),
		strings.Replace(sample, "2026-12-13", "2026-12-14", 1),
		strings.Replace(sample, "holders_n\":1", "holders_n\":2", 1),
		strings.Replace(sample, "2026-12-13T00:00:00Z\",\"counts", "2026-12-12T00:00:00Z\",\"counts", 1),
	} {
		var b Bundle
		if err := json.Unmarshal([]byte(bad), &b); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Validate(); err == nil {
			t.Fatal(bad)
		}
	}
}
func TestCacheLastGood(t *testing.T) {
	c := Cache{Path: filepath.Join(t.TempDir(), "bundle.json")}
	if err := os.WriteFile(c.Path, []byte(sample), 0600); err != nil {
		t.Fatal(err)
	}
	v := c.Load()
	if v == nil {
		t.Fatal("no snapshot")
	}
	if err := os.WriteFile(c.Path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	c.next = time.Time{}
	if c.Load() != v {
		t.Fatal("bad refresh displaced validated data")
	}
}

func TestLinkedNextDayCapture(t *testing.T) {
	const capture = "2026-12-14T11:01:02.345Z"
	const build = "2026-12-14T11:01:05.987Z"
	raw := strings.Replace(sample, `"builtAt":"2026-12-13T00:00:00Z"`, `"builtAt":"`+build+`","holders":{"read_at":"`+capture+`"}`, 1)
	raw = strings.Replace(raw, `"capturedAt":"2026-12-13T00:00:00Z"`, `"capturedAt":"`+capture+`"`, 1)
	var b Bundle
	if err := json.Unmarshal([]byte(raw), &b); err != nil {
		t.Fatal(err)
	}
	b.Earning = json.RawMessage(`{"schemaVersion":1,"builtAt":"` + build + `","as_of":"2026-12-14","since":"2026-12-10","accounts":{}}`)
	v, err := b.Validate()
	if err != nil || v.AsOf != "2026-12-13" || v.Estimates != nil || v.Current == nil || v.Earning == nil || len(v.Gaps) != 2 || !strings.Contains(v.Gaps[0], "2026-12-14") {
		t.Fatal(v, err)
	}
	replace := func(r json.RawMessage, from, to string) json.RawMessage {
		return json.RawMessage(strings.ReplaceAll(string(r), from, to))
	}
	const version = `"version":"tla-then-now-1.1.0",`
	multi := b
	multi.ThenNow = replace(replace(b.ThenNow, "2026-12-13", "2026-12-05"), `"schemaVersion"`, version+`"schemaVersion"`)
	multi.Earning = replace(b.Earning, `"schemaVersion"`, version+`"schemaVersion"`)
	v, err = multi.Validate()
	if err != nil || v.AsOf != "2026-12-05" || v.Estimates != nil || v.Current == nil || v.Earning == nil || len(v.Gaps) == 0 || !strings.Contains(v.Gaps[0], "2026-12-05") || !strings.Contains(v.Gaps[0], "2026-12-14") {
		t.Fatal(v, err)
	}
	for name, bad := range map[string]Bundle{
		"different versions": {multi.ThenNow, b.Current, replace(multi.Earning, "1.1.0", "1.0.0")},
		"older capture":      {replace(multi.ThenNow, "2026-12-05", "2026-12-15"), b.Current, multi.Earning},
		"unlinked multi-day": {multi.ThenNow, replace(b.Current, capture, build), multi.Earning},
		"capture":            {replace(b.ThenNow, capture, build), b.Current, b.Earning},
		"build":              {b.ThenNow, b.Current, replace(b.Earning, build, capture)},
		"no earning":         {b.ThenNow, b.Current, nil},
		"date":               {b.ThenNow, b.Current, replace(b.Earning, "2026-12-14\"", "2026-12-13\"")},
		"units":              {b.ThenNow, replace(b.Current, `"50"`, `"101"`), b.Earning},
		"two days":           {replace(b.ThenNow, "2026-12-13", "2026-12-12"), b.Current, b.Earning},
	} {
		if _, err := bad.Validate(); err == nil {
			t.Error(name)
		}
	}
}
