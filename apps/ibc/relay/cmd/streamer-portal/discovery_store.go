package main

import (
	"encoding/json"
	"errors"
	"log"
	"maps"
	"os"
	"path/filepath"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

// A separate file keeps the relay checkpoint small and lets us batch passive
// writes. Only the latest 7 days (up to packetLimit unique packets) survive.
type discoveryFile struct {
	Gaps     map[string]int64
	Unscoped *int64
	Repairs  map[string]map[int64]int64
	Networks map[string]string
	Heights  map[string]int64
	Dropped  int64
	Routes   []storedRoute
}
type storedRoute struct {
	Path discoveredPath
	Rows map[uint64]packetTimes
}

func (a *Analytics) loadDiscovery() error {
	if a.file == "" {
		return nil
	}
	f, e := os.Open(a.file + ".discovery")
	if os.IsNotExist(e) {
		return nil
	}
	if e != nil {
		return e
	}
	defer f.Close()
	var state discoveryFile
	if e = json.NewDecoder(f).Decode(&state); e != nil {
		return e
	}
	if len(state.Routes) > discoveryPathLimit {
		return errors.New("invalid discovery route count")
	}
	for _, feed := range a.feeds {
		if slug, ok := state.Networks[feed.Chain]; ok && slug != feed.Slug {
			return errors.New("discovery history belongs to another network")
		}
		h := a.health[feed.Chain]
		h.discoveryHealth.Height = state.Heights[feed.Chain]
		a.health[feed.Chain] = h
	}
	d := &a.discovery
	d.dropped = state.Dropped
	if state.Unscoped != nil {
		d.dropped = *state.Unscoped
		for chain, at := range state.Gaps {
			if a.known[chain] {
				d.gaps[chain] = at
			} else {
				d.dropped = max(d.dropped, at)
			}
		}
		// An older binary may have advanced only the aggregate after rollback.
		latest := d.dropped
		for _, at := range d.gaps {
			latest = max(latest, at)
		}
		if state.Dropped > latest {
			d.dropped = state.Dropped
		}
	}
	for chain, m := range state.Repairs {
		if !a.known[chain] || state.Networks[chain] == "" || len(m) > ibc.MaxBlocks {
			return errors.New("invalid repair queue")
		}
		d.repairs[chain] = m
	}
	for _, route := range state.Routes {
		p := route.Path
		if len(route.Rows)+d.count > packetLimit || !channelNumber.MatchString(p.SourceChannel) || !channelNumber.MatchString(p.DestinationChannel) || !portID.MatchString(p.SourcePort) || !portID.MatchString(p.DestinationPort) {
			return errors.New("invalid discovery route")
		}
		// Resolve labels again after a registry change. A previously unlabelled
		// counterparty may now be identifiable by its exact channel and port pair.
		for _, source := range []bool{true, false} {
			chain, kind := p.Source, ibc.Send
			if !source {
				chain, kind = p.Destination, ibc.Receive
			}
			if !a.known[chain] || state.Networks[chain] == "" {
				continue
			}
			path, ok := a.discoveryPath(chain, ibc.Observation{Kind: kind, SrcChannel: p.SourceChannel, DstChannel: p.DestinationChannel, SrcPort: p.SourcePort, DstPort: p.DestinationPort})
			if !ok {
				continue
			}
			for seq, t := range route.Rows {
				if source {
					t.Recv, t.Written = 0, 0
				} else {
					t.Send, t.Ack, t.Timeout = 0, 0, 0
				}
				if t.latest() == 0 {
					continue
				}
				rows := d.packets[path]
				if rows == nil {
					if len(d.packets) >= discoveryPathLimit {
						return errors.New("too many discovery routes")
					}
					rows = make(map[uint64]packetTimes)
					d.packets[path] = rows
				}
				prior, found := rows[seq]
				prior.Estimated = prior.Estimated || t.Estimated
				if !found {
					d.count++
				}
				if source {
					prior.AckHeight, prior.AckSigner = t.AckHeight, t.AckSigner
					prior.AckMemo, prior.AckEvidence, prior.AckPosition = t.AckMemo, t.AckEvidence, t.AckPosition
					prior.Send, prior.Ack, prior.Timeout = t.Send, t.Ack, t.Timeout
				} else {
					prior.RecvHeight, prior.RecvSigner = t.RecvHeight, t.RecvSigner
					prior.RecvMemo, prior.RecvEvidence, prior.RecvPosition = t.RecvMemo, t.RecvEvidence, t.RecvPosition
					prior.Recv, prior.Written = t.Recv, t.Written
				}
				rows[seq] = prior
			}
		}
	}
	// Older portals kept paired non-relay events in history but never displayed them.
	for k, v := range a.history {
		if v.Conflict || a.routes[k.packetPath] || len(a.routes) == 0 {
			continue
		}
		a.importPaired(v.Packet)
	}
	d.cleanup(time.Now().UnixMilli())
	return nil
}

func (a *Analytics) checkpointDiscovery() {
	a.mu.Lock()
	d := &a.discovery
	d.cleanup(time.Now().UnixMilli())
	if !d.dirty || a.file == "" {
		a.mu.Unlock()
		return
	}
	s := discoveryFile{Networks: map[string]string{}, Heights: map[string]int64{}, Dropped: d.dropped}
	for _, f := range a.feeds {
		s.Networks[f.Chain] = f.Slug
		s.Heights[f.Chain] = a.health[f.Chain].discoveryHealth.Height
	}
	unscoped := d.dropped
	s.Unscoped = &unscoped
	s.Gaps = maps.Clone(d.gaps)
	for _, at := range s.Gaps {
		s.Dropped = max(s.Dropped, at)
	}
	s.Repairs = map[string]map[int64]int64{}
	for chain, m := range d.repairs {
		s.Repairs[chain] = maps.Clone(m)
	}
	for p, rows := range d.packets {
		snapshot := make(map[uint64]packetTimes, len(rows))
		for seq, v := range rows {
			snapshot[seq] = v
		}
		s.Routes = append(s.Routes, storedRoute{p, snapshot})
	}
	d.dirty = false
	a.mu.Unlock()
	e := s.write(a.file + ".discovery")
	a.mu.Lock()
	if e != nil {
		d.dirty = true
		if !d.storageError {
			log.Print("discovery persistence unavailable")
		}
	}
	d.storageError = e != nil
	a.mu.Unlock()
}
func (s discoveryFile) write(file string) error {
	f, e := os.CreateTemp(filepath.Dir(file), ".discovery-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if e = json.NewEncoder(f).Encode(s); e == nil {
		e = f.Sync()
	}
	cerr := f.Close()
	if e != nil {
		return e
	}
	if cerr != nil {
		return cerr
	}
	return os.Rename(f.Name(), file)
}
