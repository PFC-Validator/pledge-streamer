package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archivefeed"
	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/archiveidentity"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

// A distribution may restrict an internal reader to exact HTTP origins
// at link time. Entries are comma-separated slug=origin pairs. Loopback
// remains available for local tests. Unconfigured builds use Origin.
var readerServices string

func readerOrigin(slug, raw string) (*url.URL, error) {
	u, err := archivefeed.Origin(raw)
	if readerServices == "" || (err == nil && u.Scheme == "http") {
		return u, err
	}
	for _, entry := range strings.Split(readerServices, ",") {
		lane, origin, ok := strings.Cut(entry, "=")
		if !ok || lane != slug || origin != raw {
			continue
		}
		v, e := url.Parse(origin)
		if e == nil && v.Scheme == "http" && v.User == nil && v.Hostname() != "" && v.Port() != "" && origin == "http://"+v.Host {
			return v, nil
		}
	}
	return nil, errors.New("unexpected internal reader origin")
}

var errPruned = errors.New("block pruned, an anchor-verifiable archive RPC is required")

type source struct {
	lane          store.Lane
	origin        string
	standaloneAGE bool
	client        *http.Client
	rpc           *comet.Client
}

func newSource(lane store.Lane, raw string, standalone, age bool, endpoints []comet.EndpointConfig) (*source, error) {
	lane, err := archiveidentity.Resolve(lane)
	if err != nil {
		return nil, err
	}
	s := &source{lane: lane, client: &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{IdleConnTimeout: 30 * time.Second, MaxConnsPerHost: 3}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	if standalone {
		s.standaloneAGE = age
		if len(endpoints) == 0 || raw != "" {
			return nil, errors.New("standalone RPC requires a pinned archive, an RPC endpoint and no reader URL")
		}
	} else {
		if age {
			return nil, errors.New("--age requires --standalone-rpc, native readers advertise AGE in /v1/head")
		}
		u, err := readerOrigin(lane.Slug, raw)
		if err != nil {
			return nil, err
		}
		s.origin = u.String()
	}
	if len(endpoints) > 0 {
		rpc, err := comet.New(comet.Config{ChainID: lane.ChainID, AnchorHeight: lane.AnchorHeight, AnchorHash: lane.AnchorHash, Endpoints: endpoints})
		if err != nil {
			return nil, err
		}
		s.rpc = rpc
	}
	return s, nil
}

func (s *source) get(ctx context.Context, path string, limit int64, out any) error {
	req, err := http.NewRequestWithContext(ctx, "GET", s.origin+path, nil)
	if err != nil {
		return err
	}
	r, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	switch r.StatusCode {
	case 200:
	case 204:
		if path == "/v1/changes" {
			return io.EOF
		}
		return errors.New("unexpected empty response")
	case 410:
		return errPruned
	default:
		return fmt.Errorf("source %s returned %d", path, r.StatusCode)
	}
	if r.ContentLength > limit {
		return errors.New("oversized response")
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(raw)) > limit {
		return errors.New("oversized response")
	}
	return json.Unmarshal(raw, out)
}

func (s *source) head(ctx context.Context) (archivefeed.Head, error) {
	var h archivefeed.Head
	var err error
	if s.origin == "" {
		h = archivefeed.Head{Lane: s.lane, Base: 1, LiveFrom: s.lane.AnchorHeight, AGE: s.standaloneAGE}
		h.Tip, err = s.rpc.Tip(ctx)
	} else {
		err = s.get(ctx, "/v1/head", 8192, &h)
	}
	if err != nil {
		return h, err
	}
	h.Lane.AnchorHash = strings.ToLower(h.Lane.AnchorHash)
	if h.Lane != s.lane || h.Base < 1 || h.Base > h.Tip || h.Tip < s.lane.AnchorHeight || h.LiveFrom < 1 || h.LocalFillFrom < 0 || h.LocalFillFrom >= h.LiveFrom {
		return h, errors.New("invalid source identity, anchor or height range")
	}
	return h, nil
}

// Block is shared by the foreground cursor and the independently resumed fill.
// Only explicitly pruned heights may fall back. A failed verification, timeout
// or transient outage never silently swaps the source of a retained block.
func (s *source) Block(ctx context.Context, height int64) (comet.Block, error) {
	var b comet.Block
	var err error
	if s.origin != "" {
		var p archivefeed.Pair
		err = s.get(ctx, fmt.Sprintf("/v1/block/%d", height), archivefeed.MaxPair, &p)
		if err == nil {
			b, err = comet.DecodeBlock(s.lane.ChainID, height, p.Block, p.Results)
		} else if errors.Is(err, errPruned) && s.rpc != nil {
			b, err = s.rpc.Block(ctx, height)
		}
	} else {
		b, err = s.rpc.Block(ctx, height)
	}
	if err == nil && height == s.lane.AnchorHeight && !strings.EqualFold(b.Hash, s.lane.AnchorHash) {
		return comet.Block{}, errors.New("checkpoint hash mismatch")
	}
	return b, err
}

// fillSource chooses a provider before fetching a block. The explicit RPC
// range applies only to the requested fill, never the live cursor. Outside
// that range a native verification failure still stops the fill.
type fillSource struct {
	native        *source
	from, through int64
	oldestFirst   bool
}

func (s *source) historical(from, to, through int64) (fillSource, error) {
	if s.lane.Slug != "phoenix-1" || s.lane.ChainID != "phoenix-1" || s.origin == "" || s.rpc == nil || from < 1 || through < from || through > to || through >= s.lane.AnchorHeight {
		return fillSource{}, errors.New("--historical-rpc-through requires Phoenix with an RPC endpoint and a cutoff within --fill-from..--fill-to strictly below the anchor")
	}
	return fillSource{native: s, from: from, through: through}, nil
}

func (s fillSource) Block(ctx context.Context, height int64) (comet.Block, error) {
	if s.through > 0 && height >= s.from && height <= s.through {
		return s.native.rpc.Block(ctx, height)
	}
	return s.native.Block(ctx, height)
}
