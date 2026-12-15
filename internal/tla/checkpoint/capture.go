// Package checkpoint collects scoped, point-in-time Phoenix observations.
// Checkpoints are independent of the per-block bank changes journal.
package checkpoint

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/time/rate"
)

const Registry = "terra1hwxg6s732eparz3ys7sa4t5f64ngpd2w8syrca6z7ckv3fs9uqnsvrpcqa"
const Compounder = "terra1zly98gvcec54m3caxlqexce7rus6rzgplz7eketsdz7nh750h2rqvu8uzx"

var groups = []string{"stable", "bluechip", "project", "single"}

type Checkpoint struct {
	Height                                        int64
	Hash                                          string
	Time                                          time.Time
	Registry                                      map[string]string
	Groups                                        map[string]*Group
	Gauge, NextGauge, CompounderConfig, Alliances json.RawMessage
	Gaps                                          []string
}
type Group struct {
	Contract                string
	Connector, Distribution json.RawMessage
	ConnectorState          json.RawMessage `json:",omitempty"`
	Pools                   map[string]*Pool
}
type Pool struct {
	Total, Shares string
	Config        json.RawMessage
	Stake         map[string]string
	AmpConfig     json.RawMessage
	Denom, Supply string
	Owners        map[string]string
	Pair          string
	Reserves      json.RawMessage
	SingleAsset   *SingleAsset `json:",omitempty"`
}
type client struct {
	ctx    context.Context
	base   string
	height int64
	http   *http.Client
	limit  *rate.Limiter
}

func (c *client) get(path string, out any) error {
	for retry := 0; ; retry++ {
		err := c.attempt(path, out)
		if !errors.Is(err, errRate) || retry >= 3 {
			return err
		}
		select {
		case <-c.ctx.Done():
			return c.ctx.Err()
		case <-time.After(time.Second << (retry + 1)):
		}
	}
}

var errRate = errors.New("LCD HTTP 429")

func (c *client) attempt(path string, out any) error {
	if err := c.limit.Wait(c.ctx); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(c.ctx, "GET", c.base+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "pledge-streamer/tla-checkpoint")
	h := strconv.FormatInt(c.height, 10)
	if c.height > 0 {
		req.Header.Set("x-cosmos-block-height", h)
	}
	r, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	if r.StatusCode == http.StatusTooManyRequests {
		return errRate
	}
	if r.StatusCode != 200 {
		return fmt.Errorf("LCD HTTP %d", r.StatusCode)
	}
	if c.height > 0 {
		a, b := r.Header.Get("grpc-metadata-x-cosmos-block-height"), r.Header.Get("x-cosmos-block-height")
		if a == "" && b == "" || a != "" && a != h || b != "" && b != h {
			return fmt.Errorf("expected height %s, got %q, %q", h, a, b)
		}
	}
	const maxBody = 4 << 20
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		return err
	}
	if len(raw) > maxBody || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return errors.New("invalid LCD response")
	}
	return json.Unmarshal(raw, out)
}
func (c *client) block(h int64) (Checkpoint, error) {
	var v struct {
		ID    struct{ Hash []byte } `json:"block_id"`
		Block struct {
			Header struct {
				Height int64  `json:"height,string"`
				Chain  string `json:"chain_id"`
				Time   time.Time
			}
		}
	}
	tail := "latest"
	if h > 0 {
		tail = strconv.FormatInt(h, 10)
	}
	if err := c.get("/cosmos/base/tendermint/v1beta1/blocks/"+tail, &v); err != nil {
		return Checkpoint{}, err
	}
	head := v.Block.Header
	if head.Chain != "phoenix-1" || head.Height <= 0 || h != 0 && head.Height != h || head.Time.IsZero() || len(v.ID.Hash) != 32 {
		return Checkpoint{}, errors.New("invalid Phoenix header")
	}
	return Checkpoint{Height: head.Height, Hash: strings.ToUpper(hex.EncodeToString(v.ID.Hash)), Time: head.Time, Registry: map[string]string{}, Groups: map[string]*Group{}}, nil
}
func (c *client) smart(a, body string, out any) error {
	var r struct{ Data json.RawMessage }
	if err := c.get("/cosmwasm/wasm/v1/contract/"+a+"/smart/"+url.PathEscape(base64.StdEncoding.EncodeToString([]byte(body))), &r); err != nil {
		return err
	}
	if len(r.Data) == 0 || string(r.Data) == "null" {
		return errors.New("missing smart result")
	}
	return json.Unmarshal(r.Data, out)
}

type pagination struct {
	Next string `json:"next_key"`
}

func (c *client) pages(key string, fn func(string) (string, error)) error {
	seen := map[string]bool{}
	for range 200 {
		if seen[key] {
			return errors.New("repeated LCD cursor")
		}
		seen[key] = true
		next, err := fn(url.QueryEscape(key))
		if err != nil {
			return err
		}
		if next == "" {
			return nil
		}
		key = next
	}
	return errors.New("LCD pagination limit")
}
func (c *client) scan(a, namespace string, fn func([]byte, json.RawMessage) error) error {
	prefix := append(binary.BigEndian.AppendUint16(nil, uint16(len(namespace))), namespace...)
	var prev []byte
	return c.pages(base64.StdEncoding.EncodeToString(prefix), func(cursor string) (string, error) {
		var r struct {
			Models []struct {
				Key   string
				Value []byte
			}
			Pagination *pagination
		}
		if e := c.get("/cosmwasm/wasm/v1/contract/"+a+"/state?pagination.limit=100&pagination.key="+cursor, &r); e != nil {
			return "", e
		}
		if r.Pagination == nil {
			return "", errors.New("missing pagination")
		}
		for _, row := range r.Models {
			key, e := hex.DecodeString(row.Key)
			if e != nil || bytes.Compare(key, prev) <= 0 || bytes.Compare(key, prefix) < 0 {
				return "", errors.New("invalid Wasm cursor")
			}
			if !bytes.HasPrefix(key, prefix) {
				return "", nil
			}
			prev = key
			if e := fn(key[len(prefix):], row.Value); e != nil {
				return "", e
			}
		}
		return r.Pagination.Next, nil
	})
}

type asset struct{ CW20, Native string }

func newClient(ctx context.Context, lcd string, perSec int) *client {
	return &client{ctx: ctx, base: strings.TrimRight(lcd, "/"), http: &http.Client{Timeout: 16 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, limit: rate.NewLimiter(rate.Limit(perSec), 1)}
}

// ReferenceHeight finds a Phoenix header no more than a minute before target.
// The average block time is only a search hint. The actual header decides.
func ReferenceHeight(ctx context.Context, lcd string, height int64, end, target time.Time) (int64, error) {
	c := newClient(ctx, lcd, 1)
	return locate(height, end, target, c.block)
}

func locate(height int64, end, target time.Time, block func(int64) (Checkpoint, error)) (int64, error) {
	const spacing = 5800 * time.Millisecond
	if !target.Before(end) || end.Sub(target) > 91*24*time.Hour {
		return 0, errors.New("invalid reference window")
	}
	h := height - int64(end.Sub(target)/spacing)
	for n := 0; n < 12 && h > 0 && h < height; n++ {
		b, err := block(h)
		if err != nil {
			return 0, err
		}
		diff := target.Sub(b.Time)
		if diff >= 0 && diff <= time.Minute {
			return h, nil
		}
		h += int64(diff / spacing)
		if diff < 0 {
			h--
		}
	}
	return 0, errors.New("no Phoenix block within reference window")
}

func (a asset) id() string {
	if a.CW20 != "" && a.Native == "" {
		return "cw20:" + a.CW20
	}
	if a.Native != "" && a.CW20 == "" {
		return "native:" + a.Native
	}
	return ""
}
func split(k []byte) (string, string, error) {
	if len(k) < 2 {
		return "", "", errors.New("short Wasm key")
	}
	n := int(binary.BigEndian.Uint16(k))
	k = k[2:]
	if n == 0 || len(k) <= n+2 {
		return "", "", errors.New("short asset key")
	}
	label := string(k[:n])
	k = k[n:]
	l := int(binary.BigEndian.Uint16(k))
	if l >= len(k)-2 || string(k[2:2+l]) != "cw20:" && string(k[2:2+l]) != "native:" {
		return "", "", errors.New("unknown asset key")
	}
	return label, string(k[2:]), nil
}
func (c *client) group(s *Checkpoint, name string) error {
	a := s.Registry["ASSET_STAKING__"+name]
	if !strings.HasPrefix(a, "terra1") {
		return errors.New("missing staking address")
	}
	g := &Group{Contract: a, Pools: map[string]*Pool{}}
	s.Groups[name] = g
	var pools []struct {
		Asset struct {
			Info   asset
			Amount string
		}
		Shares string `json:"total_shares"`
		Config json.RawMessage
	}
	if e := c.smart(a, `{"total_staked_balances":{}}`, &pools); e != nil {
		return e
	}
	if len(pools) == 0 {
		return errors.New("missing pools")
	}
	for _, row := range pools {
		id := row.Asset.Info.id()
		if id == "" || g.Pools[id] != nil {
			return errors.New("invalid or duplicate pool")
		}
		g.Pools[id] = &Pool{Total: row.Asset.Amount, Shares: row.Shares, Config: row.Config, Stake: map[string]string{}}
	}
	if e := c.smart(a, `{"reward_distribution":{}}`, &g.Distribution); e != nil {
		return e
	}
	if e := c.smart(s.Registry["CONNECTOR__"+name], `{"config":{}}`, &g.Connector); e != nil {
		return e
	}
	if e := c.smart(s.Registry["CONNECTOR__"+name], `{"state":{}}`, &g.ConnectorState); e != nil {
		s.Gaps = append(s.Gaps, "connector state "+name+": "+e.Error())
	}
	return c.scan(a, "shares", func(k []byte, v json.RawMessage) error {
		user, id, e := split(k)
		if e != nil {
			return e
		}
		pool := g.Pools[id]
		var count string
		if pool == nil || !strings.HasPrefix(user, "terra1") || pool.Stake[user] != "" || json.Unmarshal(v, &count) != nil {
			return fmt.Errorf("invalid stake for %s", id)
		}
		pool.Stake[user] = count
		return nil
	})
}
func (c *client) amp(s *Checkpoint) error {
	if e := c.smart(Compounder, `{"config":{}}`, &s.CompounderConfig); e != nil {
		return e
	}
	var cfg struct {
		Registry string `json:"global_config_addr"`
	}
	if json.Unmarshal(s.CompounderConfig, &cfg) != nil || cfg.Registry != Registry {
		return errors.New("wrong compounder")
	}
	return c.scan(Compounder, "asset_config", func(k []byte, v json.RawMessage) error {
		name, id, e := split(k)
		if e != nil {
			return e
		}
		var a struct {
			Info           asset `json:"asset_info"`
			Gauge, Staking string
			Denom          string `json:"amp_denom"`
		}
		if e = json.Unmarshal(v, &a); e != nil {
			return e
		}
		g := s.Groups[name]
		if g == nil || g.Contract != a.Staking || name != a.Gauge || a.Info.id() != id || !strings.HasPrefix(a.Denom, "factory/"+Compounder+"/") {
			return errors.New("compounder registry mismatch")
		}
		if g.Pools[id] == nil {
			s.Gaps = append(s.Gaps, "unlisted compounder key "+name+" "+id)
			return nil
		}
		p := g.Pools[id]
		p.Denom = a.Denom
		p.AmpConfig = v
		return nil
	})
}
func (c *client) owners(p *Pool) error {
	denom := url.QueryEscape(p.Denom)
	type coin struct{ Denom, Amount string }
	var r struct{ Amount coin }
	if e := c.get("/cosmos/bank/v1beta1/supply/by_denom?denom="+denom, &r); e != nil {
		return e
	}
	if r.Amount.Denom != p.Denom {
		return errors.New("wrong supply denom")
	}
	p.Supply = r.Amount.Amount
	p.Owners = map[string]string{}
	if p.Supply == "0" {
		return nil
	}
	return c.pages("", func(key string) (string, error) {
		var page struct {
			Owners []struct {
				Address string
				Balance coin
			} `json:"denom_owners"`
			Pagination *pagination
		}
		path := "/cosmos/bank/v1beta1/denom_owners_by_query?denom=" + denom + "&pagination.limit=100"
		if key != "" {
			path += "&pagination.key=" + key
		}
		if err := c.get(path, &page); err != nil {
			return "", err
		}
		if page.Pagination == nil {
			return "", errors.New("missing bank pagination")
		}
		for _, o := range page.Owners {
			if o.Balance.Denom != p.Denom || !strings.HasPrefix(o.Address, "terra1") || p.Owners[o.Address] != "" {
				return "", errors.New("invalid owner")
			}
			p.Owners[o.Address] = o.Balance.Amount
		}
		return page.Pagination.Next, nil
	})
}
func (c *client) reserves(id string, p *Pool) error {
	if token, ok := strings.CutPrefix(id, "cw20:"); ok {
		var v struct{ Minter string }
		if e := c.smart(token, `{"minter":{}}`, &v); e != nil {
			return e
		}
		p.Pair = v.Minter
	} else if fields := strings.Split(id, "/"); len(fields) >= 3 && fields[0] == "native:factory" {
		p.Pair = fields[1]
	}
	if !strings.HasPrefix(p.Pair, "terra1") {
		return errors.New("no LP pair")
	}
	return c.smart(p.Pair, `{"pool":{}}`, &p.Reserves)
}
func Collect(ctx context.Context, lcd string, height int64, perSec int) (Checkpoint, error) {
	c := newClient(ctx, lcd, perSec)
	s, e := c.block(height)
	if e != nil {
		return s, e
	}
	c.height = s.Height
	var addresses [][]string
	if e = c.smart(Registry, `{"all_addresses":{}}`, &addresses); e != nil {
		return s, e
	}
	for _, v := range addresses {
		if len(v) != 2 || v[0] == "" || v[1] == "" || s.Registry[v[0]] != "" {
			return s, errors.New("bad registry")
		}
		s.Registry[v[0]] = v[1]
	}
	for _, name := range groups {
		if e = c.group(&s, name); e != nil {
			return s, fmt.Errorf("%s: %w", name, e)
		}
	}
	if e = c.amp(&s); e != nil {
		return s, e
	}
	if e = c.smart(s.Registry["ASSET_GAUGE"], `{"distributions":{}}`, &s.Gauge); e != nil {
		return s, e
	}
	if e = c.smart(s.Registry["ASSET_GAUGE"], `{"distributions":{"time":"next"}}`, &s.NextGauge); e != nil {
		s.Gaps = append(s.Gaps, "next gauge: "+e.Error())
	}
	if e = c.get("/terra/alliances?pagination.limit=100", &s.Alliances); e != nil {
		s.Gaps = append(s.Gaps, "alliances: "+e.Error())
	}
	for _, name := range groups {
		for id, p := range s.Groups[name].Pools {
			if p.Denom != "" {
				if e = c.owners(p); e != nil {
					return s, fmt.Errorf("owners %s %s: %w", name, id, e)
				}
			}
			if p.Total != "0" {
				if e = c.observeAsset(s.Groups[name], id, p); e != nil {
					label := "reserves"
					if singleKind(id) != "" {
						label = "single asset"
					}
					s.Gaps = append(s.Gaps, label+" "+name+" "+id+": "+e.Error())
				}
			}
		}
	}
	c.height = 0
	b, e := c.block(s.Height)
	if e != nil {
		return s, e
	}
	if b.Hash != s.Hash || !b.Time.Equal(s.Time) {
		return s, errors.New("Phoenix header changed")
	}
	sort.Strings(s.Gaps)
	return s, s.Validate()
}
