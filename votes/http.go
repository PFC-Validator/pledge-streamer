package votes

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sort"
	"sync"
	"time"
)

type Name struct {
	Moniker  string `json:"moniker,omitempty"`
	Operator string `json:"operator,omitempty"`
}

// Names is keyed by uppercase hexadecimal consensus address.
type Names map[string]Name

type Row[P ~string] struct {
	Name
	Validator string     `json:"validator"`
	Last      *Source[P] `json:"last_vote"`
	Pinned    bool       `json:"operator_mapped"`
	Fresh     bool       `json:"fresh"`
	Eligible  bool       `json:"relay_eligible"`
}

// Write renders the validator set captured alongside the head. Only the
// request goroutine consults the live peer set, never the consensus hook.
func (i Index[P]) Write(w http.ResponseWriter, chain, slug string, height int64, next string, syncing bool, names Names, pinned func(string) bool, connected func(P) bool) {
	i.write(w, chain, slug, height, next, syncing, names, pinned, connected, "embedded", 0)
}

// WriteObserver reports an independent, receive-only peer set. It cannot
// route transactions through the node's switch, even for fresh votes.
func (i Index[P]) WriteObserver(w http.ResponseWriter, chain, slug string, height int64, syncing bool, names Names, peers int) {
	i.write(w, chain, slug, height, "", syncing, names, nil, nil, "observer", peers)
}

func (i Index[P]) write(w http.ResponseWriter, chain, slug string, height int64, next string, syncing bool, names Names, pinned func(string) bool, connected func(P) bool, mode string, peers int) {
	now := time.Now().UTC()
	rows := []Row[P]{}
	if i.slots != nil {
		for addr, slot := range *i.slots {
			v := slot.Load()
			fresh := v.fresh(height, now)
			rows = append(rows, Row[P]{Name: names[addr], Validator: addr, Last: v, Pinned: pinned != nil && pinned(addr), Fresh: fresh, Eligible: fresh && !syncing && connected != nil && connected(v.Peer)})
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Validator < rows[j].Validator })
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	body := map[string]any{"mode": mode, "chain": chain, "slug": slug, "syncing": syncing, "height": height, "next_proposer": next, "as_of": now, "validators": rows}
	if mode == "observer" {
		body["observer_peers"] = peers
	}
	_ = json.NewEncoder(w).Encode(body)
}

// Listen serves the same pod-local, read-only contract across adapters.
func Listen(handler http.HandlerFunc) (func(), error) {
	if handler == nil {
		return nil, errors.New("missing vote handler")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:8802")
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /vote_sources", handler)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8192}

	var wg sync.WaitGroup
	wg.Go(func() { _ = srv.Serve(ln) })
	return sync.OnceFunc(func() { _ = srv.Close(); wg.Wait() }), nil
}
