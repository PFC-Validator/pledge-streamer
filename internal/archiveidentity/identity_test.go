package archiveidentity

import (
	"flag"
	"strings"
	"testing"
)

func TestArchiveIdentity(t *testing.T) {
	for _, tc := range []struct {
		args string
		ok   bool
		slug string
	}{
		{"", false, ""},
		{"--slug=verona --chain-id=xion-mainnet-1 --anchor-height=27232700 --anchor-hash=" + strings.Repeat("AB", 32), true, "verona"},
		{"--slug=verona --chain-id=xion-testnet-2 --anchor-height=5 --anchor-hash=" + strings.Repeat("AB", 32), false, ""},
		{"--slug=verona --chain-id=phoenix-1 --anchor-height=5 --anchor-hash=" + strings.Repeat("AB", 32), false, ""},
		{"--slug=phoenix-1 --chain-id=xion-mainnet-1 --anchor-height=5 --anchor-hash=" + strings.Repeat("AB", 32), false, ""},
		{"--slug=phoenix-1", false, ""},
		{"--slug=phoenix-1 --anchor-height=5 --anchor-hash=" + strings.Repeat("AB", 32), true, "phoenix-1"},
		{"--slug=pledge-1 --chain-id=pledgeway-rehearsal-1 --anchor-height=5 --anchor-hash=" + strings.Repeat("AB", 32), true, "pledge-1"},
		{"--chain-id=pledge-2 --anchor-height=5 --anchor-hash=" + strings.Repeat("CD", 32), true, "pledge-2"},
		{"--slug=pledge-3 --chain-id=pledge-3 --incarnation=2 --anchor-height=6 --anchor-hash=" + strings.Repeat("DD", 32), true, "pledge-3"},
		{"--chain-id=unknown", false, ""},
		{"--slug=pledge-1 --chain-id=pledge-2 --anchor-height=5 --anchor-hash=" + strings.Repeat("AB", 32), false, ""},
		{"--slug=pledge-1 --chain-id=unknown --anchor-height=5 --anchor-hash=" + strings.Repeat("AB", 32), false, ""},
		{"--slug=pledge-3", false, ""},
		{"--chain-id=pledge-1", false, ""},
		{"--chain-id=pledge-1 --slug=phoenix-1", false, ""},
		{"--chain-id=phoenix-1 --slug=pledge-3", false, ""},
		{"--anchor-height=5", false, ""},
		{"--anchor-hash=" + strings.Repeat("AB", 32), false, ""},
		{"--anchor-height=5 --anchor-hash=" + strings.Repeat("00", 32), false, ""},
		{"--anchor-height=-1 --anchor-hash=" + strings.Repeat("AB", 32), false, ""},
		{"--incarnation=2", false, ""},
	} {
		fs := flag.NewFlagSet("check", flag.ContinueOnError)
		lane := Bind(fs)
		if err := fs.Parse(strings.Fields(tc.args)); err != nil {
			t.Fatal(err)
		}
		got, err := Resolve(*lane)
		if (err == nil) != tc.ok || tc.ok && (got.Slug != tc.slug || got.AnchorHash != strings.ToLower(got.AnchorHash)) {
			t.Errorf("%q got %#v %v", tc.args, got, err)
		}
	}
}
