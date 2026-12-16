// Package appviews samples operator-defined application reads. Public queries
// can select a name, never construct a message or trigger application work.
package appviews

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"sync/atomic"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/tokenmeta"
)

const MaxResponse = 48 << 10
const Store = "app-view"

type Request struct {
	Name     string          `json:"name"`
	Account  string          `json:"account,omitempty"`
	Contract string          `json:"contract,omitempty"`
	Denom    string          `json:"denom,omitempty"`
	Symbol   string          `json:"symbol,omitempty"`
	Msg      json.RawMessage `json:"msg,omitempty"`
}
type Plan struct {
	ChainID string    `json:"chainId"`
	Slug    string    `json:"slug"`
	Every   int64     `json:"everyBlocks"`
	Queries []Request `json:"queries"`
}

var validName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]{0,63}$`)

func Load(path string) (*Plan, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(b) > 65536 {
		return nil, errors.New("invalid view manifest size")
	}
	var p Plan
	if err = tokenmeta.Decode(bytes.NewReader(b), &p); err != nil {
		return nil, err
	}
	return &p, p.Validate()
}
func (p *Plan) Validate() error {
	if !tokenmeta.Text(p.Slug, 128) || !tokenmeta.Text(p.ChainID, 128) || p.Every < 1 || p.Every > 1000000 || len(p.Queries) < 1 || len(p.Queries) > 16 {
		return errors.New("invalid state view plan")
	}
	names := map[string]bool{}
	tokens := map[tokenmeta.Key]bool{}
	for _, q := range p.Queries {
		if names[q.Name] || !validName.MatchString(q.Name) {
			return errors.New("invalid or duplicate view name")
		}
		names[q.Name] = true
		if q.Contract != "" && !(tokenmeta.Key{CW20: q.Contract}).Valid() {
			return errors.New("invalid contract")
		}
		if q.Symbol != "" && (q.Denom == "" || !tokenmeta.Text(q.Symbol, 64)) {
			return errors.New("invalid token label")
		}
		if q.Account != "" {
			if !tokenmeta.Text(q.Account, 128) || !(tokenmeta.Key{Denom: q.Denom}).Valid() || q.Contract != "" || q.Symbol != "" || len(q.Msg) != 0 {
				return errors.New("expected fixed bank account and denom")
			}
		} else if len(q.Msg) > 0 {
			var msg map[string]json.RawMessage
			if q.Contract == "" || q.Denom != "" || len(q.Msg) > 2048 || json.Unmarshal(q.Msg, &msg) != nil || len(msg) != 1 {
				return errors.New("expected a single fixed smart request")
			}
		} else {
			k := q.Token()
			if !k.Valid() || tokens[k] {
				return errors.New("invalid or duplicate token")
			}
			tokens[k] = true
		}
	}
	return nil
}
func (q Request) Token() tokenmeta.Key {
	if q.Account != "" {
		return tokenmeta.Key{}
	}
	if q.Denom != "" {
		return tokenmeta.Key{Denom: q.Denom}
	}
	if len(q.Msg) == 0 {
		return tokenmeta.Key{CW20: q.Contract}
	}
	return tokenmeta.Key{}
}
func (p *Plan) Profile() string {
	raw, _ := json.Marshal(p)
	return fmt.Sprintf("views-v1-%x", sha256.Sum256(raw))
}

type Head struct {
	Height        int64
	Hash, AppHash []byte
	Time          time.Time
}
type Sample struct {
	Head
	Values map[string]json.RawMessage
}
type Cache struct {
	Plan *Plan
	last atomic.Pointer[Sample]
}

func (c *Cache) Clear() { c.last.Store(nil) }

func (c *Cache) Latest() *Sample {
	if c == nil {
		return nil
	}
	return c.last.Load()
}

type Read func(context.Context, Head, Request) (json.RawMessage, error)

// Publish only a complete, same-height set. A missed height is a gap, never
// a reason to advance a previous sample's height or fill with zeroes.
func (c *Cache) Observe(ctx context.Context, h Head, read Read, check func() bool) (*Sample, error) {
	if h.Height < 1 || len(h.Hash) != 32 || len(h.AppHash) != 32 || h.Time.IsZero() {
		return nil, errors.New("missing committed identity")
	}
	s := &Sample{Head: h, Values: map[string]json.RawMessage{}}
	for _, q := range c.Plan.Queries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v, err := read(ctx, h, q)
		if err != nil {
			return nil, fmt.Errorf("view %s: %w", q.Name, err)
		}
		if len(v) > MaxResponse || !json.Valid(v) || bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			return nil, fmt.Errorf("invalid view %s", q.Name)
		}
		s.Values[q.Name] = bytes.Clone(v)
	}
	if ctx.Err() != nil || !check() {
		return nil, errors.New("application state advanced")
	}
	c.last.Store(s)
	return s, nil
}
