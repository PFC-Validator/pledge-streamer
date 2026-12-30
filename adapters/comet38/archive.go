package comet38

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/archivefeed"
	"github.com/PFC-Validator/pledge-streamer/reader"
	"github.com/cometbft/cometbft/rpc/core"
	"github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/types"
)

// ArchiveSource binds a verified host and its optional state journal.
// Its local checkpoint may differ from the original archive checkpoint
// after a separately verified handoff within the same lane.
type ArchiveSource struct {
	Env                     *core.Environment
	Archive                 *archive.Archive
	Journal                 *reader.Journal
	LiveFrom, LocalFillFrom int64
}

func (s ArchiveSource) snapshot() (state.State, error) {
	st, err := s.Env.StateStore.Load()
	if err != nil {
		return st, err
	}
	if !s.Journal.Matches(s.Archive.Lane()) || st.ChainID != s.Archive.Lane().ChainID || st.Validators == nil || st.Validators.HasAddress(s.Env.PubKey.Address()) {
		return st, errors.New("unexpected chain or voting peer")
	}
	return st, nil
}

func (s ArchiveSource) write(ctx context.Context, st state.State, h int64, live bool) error {
	p, _, err := ReadPair(s.Env, st, h)
	if err != nil {
		return err
	}
	return s.Archive.Write(ctx, h, p.Block, p.Results, live)
}

// Fill uses only retained block/result pairs. Gaps never trigger remote reads.
func (s ArchiveSource) Fill(ctx context.Context) error {
	st, err := s.snapshot()
	if err != nil {
		return err
	}
	lo, hi := max(s.LocalFillFrom, s.Env.BlockStore.Base()), min(s.LiveFrom-1, st.LastBlockHeight)
	if lo > hi {
		return nil
	}
	gaps, err := s.Archive.Fill(ctx, lo, hi, nil, true)
	if err != nil {
		return err
	}
	pace := time.NewTicker(10 * time.Millisecond)
	defer pace.Stop()
	for _, gap := range gaps {
		for h := gap.End; h >= gap.Start; h-- {
			select {
			case <-ctx.Done():
				return nil
			case <-pace.C:
			}
			if err := s.write(ctx, st, h, false); err != nil {
				if errors.Is(err, archive.ErrConflict) {
					return err
				}
				log.Printf("retained fill stopped at %d: %v", h, err)
				return nil
			}
		}
	}
	return nil
}

// Progress describes a completed archive pass. A failed pass resets live
// continuity. A same-height poll does not publish another live edge.
type Progress struct {
	Saved       int64
	Consecutive bool
	Stalled     bool
}

// Follow consumes durable pairs in bounded passes. Notifications only wake
// the loop. The host decides what to do with consecutive live commits.
func (s ArchiveSource) Follow(ctx context.Context, notify func(Progress)) error {
	const id = "streamer-local-archive"
	bus := s.Env.EventBus
	sub, err := bus.Subscribe(ctx, id, types.EventQueryNewBlock, 16)
	if err != nil {
		return err
	}
	defer bus.UnsubscribeAll(context.Background(), id)
	events := sub.Out()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var synced int64
	for ctx.Err() == nil {
		st, err := s.snapshot()
		if err != nil {
			return err
		}
		tip := st.LastBlockHeight
		first, err := s.Archive.LiveNext(ctx, s.LiveFrom)
		next := first
		for n := 0; err == nil && n < 64 && next <= tip; n++ {
			err = s.write(ctx, st, next, true)
			if err == nil {
				next++
			}
		}
		if errors.Is(err, archive.ErrConflict) {
			return err
		}
		if err != nil {
			synced = 0
			notify(Progress{Stalled: true})
			log.Printf("archive stalled at %d: %v", next, err)
		} else {
			saved := min(tip, next-1)
			if _, e := s.Journal.Drain(ctx, s.Archive, saved, retainedIdentity(s.Env, st.ChainID), false); e != nil {
				log.Printf("capture stalled: %v", e)
			}
			current := next == tip+1 && !s.Env.ConsensusReactor.WaitSync()
			notify(Progress{Saved: saved, Consecutive: current && synced > 0 && first == tip && synced+1 == tip})
			synced = 0
			if current {
				synced = tip
			}
			if next <= tip {
				continue
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		case _, ok := <-events:
			if !ok {
				events = nil
			}
		}
	}
	return nil
}

// Register serves the same retained data to a separate archive worker.
// The host owns transport, listener policy and access control.
func (s ArchiveSource) Register(mux *http.ServeMux, age bool) {
	lane := s.Journal.Lane()
	reader.RegisterSource(mux, func(h int64) (archivefeed.Head, archivefeed.Pair, error) {
		st, err := s.snapshot()
		var pair archivefeed.Pair
		if err != nil {
			return archivefeed.Head{}, pair, err
		}
		head := archivefeed.Head{Lane: lane, Tip: st.LastBlockHeight, Base: s.Env.BlockStore.Base(), LiveFrom: s.LiveFrom, LocalFillFrom: s.LocalFillFrom, Profile: s.Journal.Profile(), AGE: age}
		if h > 0 && h >= head.Base && h <= head.Tip {
			pair, _, err = ReadPair(s.Env, st, h)
		}
		return head, pair, err
	})
	if s.Journal.Profile() == "" {
		return
	}
	mux.HandleFunc("GET /v1/changes", func(w http.ResponseWriter, r *http.Request) {
		st, err := s.snapshot()
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		b, err := s.Journal.Drain(ctx, s.Archive, st.LastBlockHeight, retainedIdentity(s.Env, st.ChainID), true)
		if err != nil {
			log.Printf("archive capture pending: %v", err)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if b == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(b)
	})
}
