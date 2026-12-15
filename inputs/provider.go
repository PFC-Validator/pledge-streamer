// Package inputs polls operator-selected sources outside the program callback.
package inputs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxBytes   = 64 << 10
	maxSources = 16
	timeout    = 5 * time.Second
)

type Config struct {
	Feeds []Feed `json:"feeds,omitempty"`
	Views []View `json:"views,omitempty"`
}
type Feed struct {
	Name          string `json:"name"`
	URL           string `json:"url"`
	PollSeconds   int    `json:"poll_seconds"`
	MaxAgeSeconds int    `json:"max_age_seconds"`
}
type View struct {
	Name          string `json:"name"`
	Schema        string `json:"schema"`
	View          string `json:"view"`
	PollSeconds   int    `json:"poll_seconds"`
	MaxAgeSeconds int    `json:"max_age_seconds"`
}
type observation struct {
	latest time.Time       // newest row, independent of the age of the oldest
	AsOf   time.Time       `json:"as_of"`
	Height int64           `json:"height,omitempty"`
	Data   json.RawMessage `json:"data"`
}
type source struct {
	name      string
	poll, age time.Duration
	read      func(context.Context) (observation, error)
}
type Provider struct {
	sources []source
	pool    *pgxpool.Pool
	mu      sync.RWMutex
	cache   map[string]observation
}

var namePattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_.-]{0,62}$`)

func New(ctx context.Context, cfg Config) (*Provider, error) {
	if len(cfg.Feeds)+len(cfg.Views) > maxSources {
		return nil, errors.New("too many external inputs")
	}
	p := &Provider{cache: make(map[string]observation)}
	seen := map[string]bool{}
	add := func(name string, poll, age int, read func(context.Context) (observation, error)) error {
		if !namePattern.MatchString(name) || seen[name] || poll < 1 || poll > 3600 || age < poll || age > 86400 {
			return fmt.Errorf("invalid or duplicate input name or polling bounds %q", name)
		}
		seen[name] = true
		p.sources = append(p.sources, source{name, time.Duration(poll) * time.Second, time.Duration(age) * time.Second, read})
		return nil
	}
	for _, f := range cfg.Feeds {
		u, err := url.Parse(f.URL)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || !(u.Scheme == "https" || u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback())) {
			return nil, fmt.Errorf("invalid input URL for %q", f.Name)
		}
		if err := add(f.Name, f.PollSeconds, f.MaxAgeSeconds, func(ctx context.Context) (observation, error) { return readFeed(ctx, f.URL) }); err != nil {
			return nil, err
		}
	}
	for _, v := range cfg.Views {
		if !identifier.MatchString(v.Schema) || !identifier.MatchString(v.View) {
			return nil, fmt.Errorf("invalid view identifier for %q", v.Name)
		}
		if err := add(v.Name, v.PollSeconds, v.MaxAgeSeconds, func(ctx context.Context) (observation, error) { return p.readView(ctx, v) }); err != nil {
			return nil, err
		}
	}
	if len(cfg.Views) > 0 {
		pool, err := openViews(ctx, cfg.Views)
		if err != nil {
			return nil, err
		}
		p.pool = pool
	}
	return p, nil
}

// Close releases database resources after Run has stopped.
func (p *Provider) Close() {
	if p.pool != nil {
		p.pool.Close()
	}
}

// Run refreshes each source independently. A transient failure cannot extend
// the lifetime of a cached observation.
func (p *Provider) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, s := range p.sources {
		wg.Go(func() {
			for ctx.Err() == nil {
				attempt, cancel := context.WithTimeout(ctx, timeout)
				v, err := s.read(attempt)
				cancel()
				if err == nil && !v.AsOf.IsZero() && !v.AsOf.After(time.Now()) {
					p.mu.Lock()
					p.cache[s.name] = v
					p.mu.Unlock()
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(s.poll):
				}
			}
		})
	}
	<-ctx.Done()
	wg.Wait()
	return ctx.Err()
}

// Snapshot returns a detached JSON object. A future observation is never
// substituted for historical data, even during catch-up.
func (p *Provider) Snapshot(height int64, now time.Time) (json.RawMessage, error) {
	if height < 1 {
		return nil, errors.New("invalid input height")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, s := range p.sources {
		v, ok := p.cache[s.name]
		if !ok || v.latest.After(now) || v.AsOf.After(now) || now.Sub(v.AsOf) > s.age || v.Height > height {
			return nil, fmt.Errorf("input %q missing, stale or ahead of trigger", s.name)
		}
	}
	return json.Marshal(p.cache)
}

var httpClient = &http.Client{
	Timeout:       timeout,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func readFeed(ctx context.Context, address string) (observation, error) {
	var v observation
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return v, err
	}
	res, err := httpClient.Do(req)
	if err != nil {
		return v, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return v, fmt.Errorf("feed HTTP status %d", res.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	if err != nil || len(raw) > maxBytes || json.Unmarshal(raw, &v) != nil || v.AsOf.IsZero() || v.Height < 0 || len(v.Data) == 0 || bytes.Equal(v.Data, []byte("null")) {
		return observation{}, errors.New("invalid or oversized price feed")
	}
	return v, nil
}
