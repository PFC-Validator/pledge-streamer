package gqlapi

import (
	"strings"
	"testing"
)

func TestChainModules(t *testing.T) {
	for _, tc := range []struct {
		slug, chain   string
		terra, verona bool
	}{
		{"phoenix-1", "phoenix-1", true, false},
		{"verona", "xion-mainnet-1", false, true},
		{"pledge-3", "phoenix-1", false, false},
		{"verona", "phoenix-1", false, false},
		{"test", "xion-mainnet-1", false, false},
	} {
		for _, live := range []bool{false, true} {
			root := Root{module: moduleFor(tc.slug, tc.chain)}
			s, err := root.schema(live)
			if err != nil {
				t.Fatal(err)
			}
			for query, want := range map[string]bool{
				"{archive{chainId} block{height}}":                              true,
				"{transactionHistory{items{veronaEvents}}}":                     tc.verona,
				"{tlaLiquidity{digest} tlaLiquidityShadow tlaRewards{height}}":  tc.terra,
				`{contractCohorts(contract:"app",senderKind:"terra20"){scope}}`: tc.terra,
			} {
				if got := len(s.Validate(query)) == 0; got != want {
					t.Fatalf("%s %s live=%v %s: %v", tc.slug, tc.chain, live, query, s.Validate(query))
				}
			}
			res := s.Exec(t.Context(), `{__type(name:"TLARewards"){name} __schema{subscriptionType{name}}}`, "", nil)
			if len(res.Errors) > 0 || strings.Contains(string(res.Data), "TLARewards") != tc.terra || strings.Contains(string(res.Data), "Subscription") != live {
				t.Fatal(tc, res.Errors, string(res.Data))
			}
		}
	}
}
