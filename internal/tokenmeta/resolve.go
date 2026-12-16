package tokenmeta

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

type Unit struct {
	Denom    string
	Exponent *int32
}
type Bank struct {
	Base, Display, Name, Symbol string
	Units                       []Unit `json:"denom_units"`
}

// Resolve uses the same display-unit rules for an in-process ABCI query and
// a separately prepared snapshot. Never infer precision from an IBC trace.
func Resolve(ctx context.Context, a Key, labelOverride, registry string, b Bank, smart func(context.Context, string, string, any) error) (Entry, error) {
	e := Entry{Key: a}
	if a.CW20 != "" {
		var v struct {
			Symbol, Name string
			Decimals     *int32
		}
		if err := smart(ctx, a.CW20, `{"token_info":{}}`, &v); err != nil {
			return e, err
		}
		source := "cw20.token_info"
		if v.Symbol != "" {
			e.Symbol, e.SymbolSource = &v.Symbol, &source
		}
		if v.Name != "" {
			e.Name, e.NameSource = &v.Name, &source
		}
		if v.Decimals != nil {
			e.Decimals, e.DecimalsSource = v.Decimals, &source
		}
		return e, nil
	}
	if b.Base != a.Denom {
		return e, errors.New("mismatched bank denom")
	}
	source := "bank"
	if labelOverride != "" {
		label := "operator"
		e.Symbol, e.SymbolSource = &labelOverride, &label
	} else if b.Symbol != "" && !strings.Contains(b.Symbol, "/") && !strings.HasPrefix(strings.ToLower(b.Symbol), "0x") {
		e.Symbol, e.SymbolSource = &b.Symbol, &source
	}
	if b.Name != "" && !strings.Contains(b.Name, "/") {
		e.Name, e.NameSource = &b.Name, &source
	}
	// An IBC trace's base unit alone says nothing about display precision.
	for _, unit := range b.Units {
		if b.Display != "" && unit.Denom == b.Display && unit.Exponent != nil {
			if e.Decimals != nil {
				return e, errors.New("duplicate bank display unit")
			}
			e.Decimals, e.DecimalsSource = unit.Exponent, &source
		}
	}
	if e.Decimals == nil && registry != "" {
		msg, _ := json.Marshal(map[string]any{"native_token": map[string]string{"denom": a.Denom}})
		var d *int32
		if err := smart(ctx, registry, string(msg), &d); err != nil {
			return e, err
		}
		if d != nil {
			src := "astroport:" + registry
			e.Decimals, e.DecimalsSource = d, &src
		}
	}
	return e, nil
}
