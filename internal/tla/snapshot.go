// Package tla validates the public TLA snapshots before they enter the archive API.
// The query path never contacts a remote service.
package tla

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"sync"
	"time"
)

const Source = "https://raw.githubusercontent.com/thealliancedao/tla-core/main/tla-whales/"
const MaxSize = 3 << 20

type Bundle struct {
	ThenNow json.RawMessage `json:"thenNow"`
	Current json.RawMessage `json:"current,omitempty"`
	Earning json.RawMessage `json:"earning,omitempty"`
}
type View struct {
	ThenNow                                 string
	Current, Earning                        *string
	Source, AsOf, BuiltAt, Coverage, Digest string
	Gaps                                    []string
	Estimates                               *string
}
type day struct {
	D     string
	Price float64 `json:"luna_usd"`
}
type period struct {
	Version       string
	SchemaVersion int
	AsOf          string `json:"as_of"`
	BuiltAt       time.Time
	Now           day
	Series        []day
	Repaired      int `json:"repaired_pool_days"`
	Pools         []struct {
		Key string
		Now struct {
			Weekly float64 `json:"weekly_rewards_usd"`
		}
	}
}
type holder struct {
	Address            string `json:"a"`
	LP, Protocol, Kind string
}
type current struct {
	SchemaVersion int
	CapturedAt    time.Time
	Counts        struct {
		Pools, Failed int
		Limited       bool `json:"limit_reached"`
	}
	Accounts map[string]json.RawMessage
	Pools    []struct {
		Key      string
		Total    string `json:"total_lp"`
		Complete bool
		Count    int `json:"holders_n"`
		Holders  []holder
	}
}

var invalid = errors.New("invalid or inconsistent TLA snapshot")

func (b Bundle) Validate() (*View, error) {
	var p period
	if len(b.ThenNow)+len(b.Current)+len(b.Earning) > MaxSize || json.Unmarshal(b.ThenNow, &p) != nil ||
		p.SchemaVersion != 1 || len(p.Series) == 0 || len(p.Pools) == 0 || p.BuiltAt.IsZero() || p.AsOf != p.Now.D ||
		p.AsOf > time.Now().UTC().Add(5*time.Minute).Format(time.DateOnly) ||
		p.Now.Price <= 0 || p.Series[len(p.Series)-1].D != p.AsOf {
		return nil, invalid
	}
	prev := ""
	for _, d := range p.Series {
		if _, err := time.Parse(time.DateOnly, d.D); err != nil || d.D <= prev {
			return nil, invalid
		}
		prev = d.D
	}
	weekly := map[string]float64{}
	for _, pool := range p.Pools {
		if _, dup := weekly[pool.Key]; dup || pool.Key == "" || pool.Now.Weekly < 0 {
			return nil, invalid
		}
		weekly[pool.Key] = pool.Now.Weekly / p.Now.Price
	}
	encoded, err := json.Marshal(b)
	if err != nil {
		return nil, invalid
	}
	v := &View{ThenNow: string(b.ThenNow), Source: Source, AsOf: p.AsOf, BuiltAt: p.BuiltAt.UTC().Format(time.RFC3339Nano), Digest: fmt.Sprintf("%x", sha256.Sum256(encoded)),
		Coverage: fmt.Sprintf("%s through %s, %d published observations", p.Series[0].D, p.AsOf, len(p.Series)), Gaps: []string{}}
	if p.Repaired > 0 {
		v.Gaps = append(v.Gaps, fmt.Sprintf("%d repaired pool days", p.Repaired))
	}
	// The daily price series can lag behind the latest holder
	// capture. Accept this only when both other documents can be tied
	// to that same publication. Never impute rewards across dates.
	captureDay := p.AsOf
	var multiDay bool
	if len(b.Current) > 0 {
		var c current
		if json.Unmarshal(b.Current, &c) != nil || c.SchemaVersion != 1 || len(c.Pools) == 0 || len(c.Pools) != c.Counts.Pools || c.Accounts == nil {
			return nil, invalid
		}
		captureDay = c.CapturedAt.UTC().Format(time.DateOnly)
		if captureDay != p.AsOf {
			var link struct {
				Holders struct {
					ReadAt time.Time `json:"read_at"`
				}
			}
			if len(b.Earning) == 0 || json.Unmarshal(b.ThenNow, &link) != nil ||
				!link.Holders.ReadAt.Equal(c.CapturedAt) ||
				captureDay < p.AsOf ||
				p.BuiltAt.Before(c.CapturedAt) || p.BuiltAt.After(time.Now().Add(5*time.Minute)) ||
				p.BuiltAt.UTC().Format(time.DateOnly) != captureDay {
				return nil, invalid
			}
			v.Gaps = append(v.Gaps, fmt.Sprintf("price series through %s, holdings and earnings dated %s, cross-day estimates unavailable", p.AsOf, captureDay))
			// A stalled price series can span multiple daily publications.
			multiDay = c.CapturedAt.UTC().AddDate(0, 0, -1).Format(time.DateOnly) != p.AsOf
			weekly = nil
		}
		if c.Counts.Failed > 0 || c.Counts.Limited {
			v.Gaps = append(v.Gaps, fmt.Sprintf("provider requests failed=%d limited=%t", c.Counts.Failed, c.Counts.Limited))
		}
		estimates, err := allocate(c, weekly, v)
		if err != nil {
			return nil, err
		}
		raw := string(b.Current)
		v.Current = &raw
		if captureDay == p.AsOf {
			v.Estimates = &estimates
		}
	} else {
		v.Gaps = append(v.Gaps, "current unavailable")
	}
	if len(b.Earning) > 0 {
		var e struct {
			Version       string
			SchemaVersion int
			AsOf          string `json:"as_of"`
			Accounts      map[string]json.RawMessage
			Since         string
			BuiltAt       time.Time
		}
		if json.Unmarshal(b.Earning, &e) != nil || e.SchemaVersion != 1 || e.AsOf != captureDay || (captureDay != p.AsOf && !e.BuiltAt.Equal(p.BuiltAt)) || e.Accounts == nil || e.BuiltAt.IsZero() {
			return nil, invalid
		}
		if multiDay && (p.Version == "" || e.Version != p.Version) {
			return nil, invalid
		}
		if _, err := time.Parse(time.DateOnly, e.Since); err != nil || e.Since > e.AsOf {
			return nil, invalid
		}
		raw := string(b.Earning)
		v.Earning = &raw
	} else {
		v.Gaps = append(v.Gaps, "earning unavailable")
	}
	return v, nil
}

// Published LP units already combine direct and amp-backed ownership.
// Never add the compounder or allocate the unaccounted portion a second time.
// Reward and price inputs are estimates, LP arithmetic stays integral.
func allocate(c current, weekly map[string]float64, v *View) (string, error) {
	wallets, apps, groups := map[string]float64{}, map[string]float64{}, map[string]float64{}
	seen := map[string]bool{}
	for _, pool := range c.Pools {
		if pool.Key == "" || seen[pool.Key] || len(pool.Holders) != pool.Count {
			return "", invalid
		}
		seen[pool.Key] = true
		total, ok := new(big.Int).SetString(pool.Total, 10)
		if !ok || total.Sign() < 0 || total.BitLen() > 256 {
			return "", invalid
		}
		if !pool.Complete {
			v.Gaps = append(v.Gaps, "incomplete attribution for "+pool.Key)
		}
		remaining := new(big.Int).Set(total)
		counted := map[string]bool{}
		for _, h := range pool.Holders {
			units, ok := new(big.Int).SetString(h.LP, 10)
			if !ok || units.Sign() < 0 || h.Address == "" || counted[h.Address] || remaining.Sub(remaining, units).Sign() < 0 {
				return "", invalid
			}
			counted[h.Address] = true
			if _, priced := weekly[pool.Key]; !priced || total.Sign() == 0 {
				continue
			}
			frac, _ := new(big.Rat).SetFrac(units, total).Float64()
			reward := weekly[pool.Key] * frac
			wallets[h.Address] += reward
			app := h.Protocol
			if app == "" {
				app = "unlabeled"
			}
			apps[app] += reward
			groups[h.Kind] += reward
		}
	}
	for k := range weekly {
		if !seen[k] {
			v.Gaps = append(v.Gaps, "missing holder pool "+k)
		}
	}
	b, err := json.Marshal(map[string]any{"weekly_luna_by_holder": wallets, "weekly_luna_by_app": apps, "weekly_luna_by_kind": groups})
	return string(b), err
}

// File is replaced atomically by the importer. A bad refresh cannot displace
// a validated bundle. All fields returned for one query share the same version.
type Cache struct {
	Path string
	mu   sync.Mutex
	last *View
	next time.Time
}

func (c *Cache) Load() *View {
	if c == nil || c.Path == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if time.Now().Before(c.next) {
		return c.last
	}
	c.next = time.Now().Add(time.Minute)
	f, err := os.Open(c.Path)
	if err != nil {
		return c.last
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, MaxSize+1))
	var b Bundle
	if err != nil || len(raw) > MaxSize || json.Unmarshal(bytes.TrimSpace(raw), &b) != nil {
		return c.last
	}
	if v, err := b.Validate(); err == nil && (c.last == nil || v.AsOf >= c.last.AsOf) {
		c.last = v
	}
	return c.last
}
