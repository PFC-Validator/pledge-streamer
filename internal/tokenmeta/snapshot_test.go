package tokenmeta

import (
	"strings"
	"testing"
)

func TestStrictInput(t *testing.T) {
	for _, s := range []string{`{"unknown":true}`, `{}{}`, "{}" + strings.Repeat(" ", 4<<20)} {
		if err := Decode(strings.NewReader(s), new(Snapshot)); err == nil {
			t.Fatal("accepted invalid snapshot")
		}
	}
	src, sym := "operator", "bad\u202e"
	bad := int32(-1)
	key := Key{Denom: "uluna"}
	ok := Entry{Key: key, Decimals: new(int32), DecimalsSource: &src}
	for _, entries := range [][]Entry{{ok, ok}, {{Key: key}}, {{Key: key, Decimals: &bad, DecimalsSource: &src}}, {{Key: key, Symbol: &sym, SymbolSource: &src}}, {{Key: key, Decimals: new(int32)}}} {
		s := Snapshot{ChainID: "test", Slug: "lane", Incarnation: 1, Height: 30, Hash: strings.Repeat("A", 64), Tokens: entries}
		if err := s.Validate(); err == nil {
			t.Fatal(entries)
		}
	}
}
