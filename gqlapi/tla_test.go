package gqlapi

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

const tlaSample = `{"thenNow":{"schemaVersion":1,"as_of":"2026-12-13","builtAt":"2026-12-13T00:00:00Z","now":{"d":"2026-12-13","luna_usd":0.5},"series":[{"d":"2026-12-13"}],"pools":[{"key":"pool1","now":{"weekly_rewards_usd":25}}]},"current":{"schemaVersion":1,"capturedAt":"2026-12-13T00:00:00Z","counts":{"pools":1},"pools":[{"key":"pool1","holders_n":1,"total_lp":"100","complete":true,"holders":[{"a":"acct","lp":"50","amp_pct":40,"direct_pct":10,"kind":"contract","protocol":"app"}]}],"accounts":{}}}`

func TestTLA(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bundle.json")
	if err := os.WriteFile(path, []byte(tlaSample), 0600); err != nil {
		t.Fatal(err)
	}
	for _, filename := range []string{"", path} {
		schema, err := HistoricalWithSnapshots(nil, 1, filename)
		if err != nil {
			t.Fatal(err)
		}
		res := schema.Exec(t.Context(), "{tlaLiquidity{thenNow current earning source asOf coverage gaps estimates digest}}", "", nil)
		if len(res.Errors) > 0 {
			t.Fatal(res.Errors)
		}
		if filename == "" {
			if string(res.Data) != `{"tlaLiquidity":null}` {
				t.Fatal(string(res.Data))
			}
			continue
		}
		var data struct {
			TLALiquidity struct {
				ThenNow, Current, Estimates, AsOf string
				Earning                           *string
				Gaps                              []string
			}
		}
		if err := json.Unmarshal(res.Data, &data); err != nil {
			t.Fatal(err)
		}
		q := data.TLALiquidity
		var values map[string]map[string]float64
		if !json.Valid([]byte(q.ThenNow)) || !json.Valid([]byte(q.Current)) || q.Earning != nil || len(q.Gaps) != 1 || q.AsOf != "2026-12-13" || json.Unmarshal([]byte(q.Estimates), &values) != nil || values["weekly_luna_by_holder"]["acct"] != 25 || values["weekly_luna_by_app"]["app"] != 25 {
			t.Fatal(string(res.Data))
		}
	}
}
