// Package tokenmeta stores bounded, height-pinned token observations.
// Keys are chain-local and case-sensitive. A CW20 address and an identical
// bank denom are two different assets.
package tokenmeta

import (
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const MaxTokens = 4096
const MaxBytes = 4 << 20

type Key struct {
	Denom string `json:"denom,omitempty"`
	CW20  string `json:"cw20,omitempty"`
}

var (
	denom    = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9/:._-]{2,127}$`)
	ibc      = regexp.MustCompile(`^ibc/[A-F0-9]{64}$`)
	contract = regexp.MustCompile(`^[a-z][a-z0-9]{0,31}1[02-9ac-hj-np-z]{38,58}$`)
	hash     = regexp.MustCompile(`^[0-9A-F]{64}$`)
)

func (k Key) Valid() bool {
	if k.CW20 != "" {
		return k.Denom == "" && contract.MatchString(k.CW20)
	}
	return denom.MatchString(k.Denom) && (!strings.HasPrefix(k.Denom, "ibc/") || ibc.MatchString(k.Denom))
}

type Entry struct {
	Key
	Symbol         *string `json:"symbol,omitempty"`
	Name           *string `json:"name,omitempty"`
	Decimals       *int32  `json:"decimals,omitempty"`
	SymbolSource   *string `json:"symbolSource,omitempty"`
	NameSource     *string `json:"nameSource,omitempty"`
	DecimalsSource *string `json:"decimalsSource,omitempty"`
}
type Snapshot struct {
	ChainID     string  `json:"chainId"`
	Slug        string  `json:"slug"`
	Incarnation int     `json:"incarnation"`
	Height      int32   `json:"height"`
	Hash        string  `json:"hash"`
	Tokens      []Entry `json:"tokens"`
}

func Text(s string, limit int) bool {
	if s == "" || len(s) > limit || strings.TrimSpace(s) != s || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) {
			return false
		}
	}
	return true
}

func field(s *string, n int) bool { return s == nil || Text(*s, n) }

func (e Entry) Valid() bool {
	return !(!e.Key.Valid() || e.Symbol == nil && e.Name == nil && e.Decimals == nil ||
		!field(e.Symbol, 64) || !field(e.Name, 256) || e.Decimals != nil && (*e.Decimals < 0 || *e.Decimals > 255) ||
		(e.Symbol == nil) != (e.SymbolSource == nil) || (e.Name == nil) != (e.NameSource == nil) || (e.Decimals == nil) != (e.DecimalsSource == nil) ||
		!field(e.SymbolSource, 128) || !field(e.NameSource, 128) || !field(e.DecimalsSource, 128))
}

func (s Snapshot) Validate() error {
	if !Text(s.ChainID, 128) || !Text(s.Slug, 128) || s.Incarnation < 1 || s.Height < 1 || !hash.MatchString(s.Hash) || len(s.Tokens) == 0 || len(s.Tokens) > MaxTokens {
		return errors.New("invalid token snapshot header or size")
	}
	seen := map[Key]bool{}
	for _, e := range s.Tokens {
		if seen[e.Key] || !e.Valid() {
			return errors.New("invalid or duplicate token snapshot entry")
		}
		seen[e.Key] = true
	}
	return nil
}

// Decode strictly bounds both the capture plan and the resulting snapshot.
func Decode(r io.Reader, dst any) error {
	const max = MaxBytes
	lim := &io.LimitedReader{R: r, N: max + 1}
	d := json.NewDecoder(lim)
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF || lim.N == 0 {
		return errors.New("oversized or trailing input")
	}
	return nil
}
