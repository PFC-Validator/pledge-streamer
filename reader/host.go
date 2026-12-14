package reader

import (
	"context"
	"encoding/json"
	"github.com/PFC-Validator/pledge-streamer/archivefeed"
	"github.com/PFC-Validator/pledge-streamer/signals"
	"net/http"
	"strconv"
)

// NewLiveFeed connects an embedded host's already verified event stream.
// The caller owns admission ordering and must close the feed on shutdown.
func NewLiveFeed(ctx context.Context, c Config, detector signals.Detector) (*signals.Feed, error) {
	l := c.Lane
	f := signals.NewFeed(l.ChainID, detector)
	if len(c.IBCRoutes) > 0 {
		if err := f.EnableIBC(c.IBCRoutes); err != nil {
			return nil, err
		}
	}
	id := signals.Identity{Lane: l.Slug, Chain: l.ChainID, Incarnation: l.Incarnation}
	if err := f.ConfigureHost(ctx, c.Manifest, id, c.Local, c.Admissions); err != nil {
		return nil, err
	}
	return f, nil
}

// Source returns the available range and optionally a pair from the same
// snapshot. Height zero requests metadata only. A missing retained pair is
// an error, distinct from an explicitly pruned height.
type Source func(height int64) (archivefeed.Head, archivefeed.Pair, error)

func RegisterSource(mux *http.ServeMux, source Source) {
	serve := func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		var height int64
		if raw := req.PathValue("height"); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n < 1 {
				w.WriteHeader(400)
				return
			}
			height = n
		}
		h, p, err := source(height)
		switch {
		case err != nil || h.Tip < 1:
			w.WriteHeader(503)
		case height == 0:
			reply(w, h)
		case height < h.Base:
			w.WriteHeader(410)
		case height > h.Tip:
			w.WriteHeader(404)
		case len(p.Block)+len(p.Results) > archivefeed.MaxPair-128:
			w.WriteHeader(413)
		case !json.Valid(p.Block) || !json.Valid(p.Results):
			w.WriteHeader(503)
		default:
			reply(w, p)
		}
	}
	mux.HandleFunc("GET /v1/head", serve)
	mux.HandleFunc("GET /v1/block/{height}", serve)
}

func (r *Reader) retained(n int64) (archivefeed.Head, archivefeed.Pair, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if n <= 0 || n < r.head.Base || n > r.head.Tip {
		return r.head, archivefeed.Pair{}, nil
	}
	return r.head, r.recent[n-r.head.Base].data, nil
}
