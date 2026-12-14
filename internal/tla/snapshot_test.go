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
