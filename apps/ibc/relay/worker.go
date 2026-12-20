// Package relay is the per-chain ICS-20 execution worker for Streamer.
// All signing is local to the chain receiving a message. Peers are read-only.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	"golang.org/x/sync/errgroup"
	"path/filepath"
)

type Config struct {
	Race         *RaceConfig       `json:"race,omitempty"`
	ExecutionRPC string            `json:"execution_rpc,omitempty"`
	IBCOnly      *IBCOnly          `json:"ibc_only,omitempty"`
	Profile      string            `json:"profile,omitempty"`
	Standby      bool              `json:"standby,omitempty"`
	Chain        string            `json:"chain_id"`
	Feed         string            `json:"feed"`
	RPC          string            `json:"local_rpc"`
	Mesh         Mesh              `json:"mesh"`
	Peers        map[string]string `json:"peers"`
	Routes       []ibc.Route       `json:"routes"`
	Tx           *tx.Config        `json:"tx,omitempty"`
	Journal      string            `json:"journal,omitempty"`
	MaxAttempts  int               `json:"max_attempts,omitempty"`
}

func (c Config) validate(live bool) (string, error) {
	if c.Race != nil && !c.Race.validAddress() {
		return "", errors.New("race.listen requires 127.0.0.1 and an unprivileged port")
	}
	if c.Race != nil && (live || c.Standby || c.IBCOnly != nil || c.Profile != "" || !c.Race.validMode(c.Tx) || !filepath.IsAbs(c.Race.File) || len(c.Routes) != 1 || c.Routes[0].A.Chain != c.Chain || len(c.Peers) != 1 || c.Peers[c.Routes[0].B.Chain] == "") {
		return "", errors.New("race tracking requires one oriented unsigned simulation pair")
	}
	if c.ExecutionRPC != "" && (c.Chain != "secret-4" || c.IBCOnly != nil || c.Standby || c.Profile != "" || !validEndpoint(c.ExecutionRPC, false)) {
		return "", errors.New("external execution requires a separate Secret worker and explicit HTTPS endpoint")
	}
	if c.IBCOnly != nil {
		return "", c.validateOnly(live)
	}
	if c.Standby || c.Profile != "" || c.Chain == ibc.Pledge2Chain {
		return "", c.validateStandby(live)
	}
	prefix := map[string]string{"phoenix-1": "terra", "injective-1": "inj", "secret-4": "secret", "osmosis-1": "osmo"}[c.Chain]
	if prefix == "" || len(c.Peers) == 0 || len(c.Peers) > 3 || c.Mesh.Listen == "" {
		return "", errors.New("missing supported local chain, peer or listen address")
	}
	if _, err := ibc.New(c.Chain, c.Routes); err != nil {
		return "", err
	}
	for id, url := range c.Peers {
		if id == c.Chain || id != "phoenix-1" && id != "osmosis-1" && id != "injective-1" && id != "secret-4" || !validEndpoint(url, false) {
			return "", errors.New("invalid peer")
		}
		found := false
		for _, r := range c.Routes {
			if r.A.Chain == id && r.B.Chain == c.Chain || r.A.Chain == c.Chain && r.B.Chain == id {
				found = true
			}
		}
		if !found {
			return "", errors.New("no local channel for peer")
		}
	}
	if c.Tx == nil {
		if live {
			return "", errors.New("no broadcast account")
		}
		// A valid inert placeholder solely for constructing unsigned messages.
		return bech32.ConvertAndEncode(prefix, make([]byte, 20))
	}
	if c.Tx.ChainID != c.Chain || c.Tx.Broadcast != live || !live && c.Tx.Signer != "" {
		return "", errors.New("live flag, chain and signing policy must agree")
	}
	return c.Tx.Address, c.Tx.Validate()
}

type worker struct {
	validators light.ValidatorCache
	cfg        Config
	signer     string
	local      *endpoint
	target     Source
	execution  executionNode
	peers      map[string]*endpoint
	ledger     *ledger
}

func Run(ctx context.Context, c Config, live bool) error {
	signer, err := c.validate(live)
	if err != nil {
		return err
	}
	if c.IBCOnly != nil {
		return runOnly(ctx, c)
	}
	if c.Standby {
		return runStandby(ctx, c, false)
	}
	tlsConf, err := c.Mesh.config()
	if err != nil {
		return err
	}
	n, err := connect(c.Chain, c.RPC, c.Feed, nil)
	if err != nil {
		return err
	}
	w := &worker{cfg: c, signer: signer, local: n, target: n, execution: n, peers: map[string]*endpoint{}}
	if c.ExecutionRPC != "" {
		execution, err := externalNode(c.ExecutionRPC, n)
		if err != nil {
			return err
		}
		w.execution = execution
		w.target = verifiedTarget{n}
	}
	for id, addr := range c.Peers {
		peer, err := connect(id, addr, addr, tlsConf.Clone())
		if err != nil {
			return err
		}
		w.peers[id] = peer
	}
	if live {
		w.ledger, err = openLedger(c.Journal, c.Chain, signer, c.MaxAttempts)
		if err != nil {
			return err
		}
		defer w.ledger.lock.Close()
	}
	hub := &feedHub{changed: make(chan struct{})}
	feed := n.snapshot
	if c.Race != nil {
		feed = hub.get
	}
	srv := &http.Server{Addr: c.Mesh.Listen, TLSConfig: tlsConf, Handler: peerHandler(n, feed), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	g, run := errgroup.WithContext(ctx)
	g.Go(func() error {
		err := srv.ListenAndServeTLS("", "")
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	g.Go(func() error { <-run.Done(); return srv.Close() })
	if c.Race != nil {
		g.Go(func() error { return w.runRaces(run, hub) })
	} else {
		g.Go(func() error { return w.loop(run) })
	}
	if c.Tx != nil && !live {
		g.Go(func() error { return w.probe(run) })
	}
	return g.Wait()
}

func paths(routes []ibc.Route, here, peer string) []ibc.Route {
	var result []ibc.Route
	for _, r := range routes {
		if r.B.Chain == here {
			r.A, r.B = r.B, r.A
		}
		if r.A.Chain == here && r.B.Chain == peer {
			result = append(result, r)
		}
	}
	return result
}

// Schedule only actions owned by this chain. Receiving a packet is the
// destination worker's job. Both acknowledgement and timeout belong to source.
func jobs(r ibc.Route, local, peer ibc.Snapshot) []Job {
	var todo []Job
	for _, x := range []struct {
		kind string
		s    ibc.Snapshot
	}{{"recv", peer}, {"ack", peer}, {"timeout", local}} {
		for i := len(x.s.Events) - 1; i >= 0; i-- {
			j := Job{x.kind, x.s.Events[i]}
			if !matches(j, r.A, r.B) {
				continue
			}
			if terminal(j, local) || j.Kind == "timeout" && terminal(Job{"recv", j.Hint}, peer) {
				continue
			}
			todo = append(todo, j)
		}
	}
	return todo
}
func terminal(j Job, s ibc.Snapshot) bool {
	for _, e := range s.Events {
		if e.Src != j.Hint.Src || e.Dst != j.Hint.Dst || e.Sequence != j.Hint.Sequence {
			continue
		}
		if j.Kind == "recv" && (e.Kind == ibc.Receive || e.Kind == ibc.WriteAck) || j.Kind != "recv" && (e.Kind == ibc.Acknowledge || e.Kind == ibc.Timeout) {
			return true
		}
	}
	return false
}

func (w *worker) attempt(ctx context.Context, r ibc.Route, j Job) error {
	ctx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	msgs, err := w.ledger.prepare(ctx, w.target, w.peers[r.B.Chain], r.A, r.B, j, w.signer)
	if err != nil {
		return err
	}
	if w.cfg.Tx == nil {
		slog.Info("verified packet", "id", j.id(), "updates", len(msgs)-1)
		return nil
	}
	result, err := tx.SubmitReserved(ctx, w.execution, *w.cfg.Tx, msgs, func(res tx.Result) error {
		if w.ledger == nil {
			return errors.New("live ledger required")
		}
		return w.ledger.reserve(j.id(), res)
	})
	if l := w.ledger; l != nil && l.Pending == j.id() {
		if result.TimeoutHeight != 0 {
			l.Attempts[j.id()] = result
		}
		if saveErr := l.save(); saveErr != nil {
			return saveErr
		}
	}
	if err != nil {
		return fmt.Errorf("transaction: %w", err)
	}
	slog.Info("packet transaction", "id", j.id(), "gas", result.GasLimit, "fee", result.Fee, "check_tx_accepted", result.Broadcast, "hash", result.Hash)
	return nil
}

type mark struct {
	next time.Time
	done bool
}

func (w *worker) loop(ctx context.Context) error {
	tick := time.NewTicker(350 * time.Millisecond)
	defer tick.Stop()
	if w.ledger != nil {
		stop := w.ledger.startPackets(ctx, w.target)
		defer stop()
	}
	state := map[string]mark{}
	warned := map[string]time.Time{}
	warn := func(key string, err error) {
		if time.Since(warned[key]) > 30*time.Second {
			slog.Warn("relay deferred", "path", key, "error", err)
			warned[key] = time.Now()
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		local, err := w.local.snapshot(ctx)
		if err != nil {
			warn("local", err)
			continue
		}
		if l := w.ledger; l != nil {
			if l.failed {
				return errors.New("journal persistence failed")
			}
			// Capture local sends even while a transaction is pending or a
			// peer is down. The observer can evict a send before it expires.
			if err = l.observeSends(w.cfg.Routes, local); errors.Is(err, errQueueFull) {
				warn("journal", err)
			} else if err != nil {
				return err
			}
			if l.Pending != "" {
				if err = l.confirm(ctx, w.execution, local.Blocks[len(local.Blocks)-1].Height); err != nil {
					warn("confirmation", err)
				}
				if l.Pending != "" {
					continue
				}
			}
			if len(l.Attempts) >= l.limit {
				warn("budget", errors.New("live attempt limit reached"))
				continue
			}
		}
		type sample struct {
			chain string
			s     ibc.Snapshot
			err   error
		}
		ch := make(chan sample, len(w.peers))
		for id, p := range w.peers {
			go func() { s, e := p.snapshot(ctx); ch <- sample{id, s, e} }()
		}
		for range w.peers {
			v := <-ch
			if v.err != nil {
				warn(v.chain, v.err)
				continue
			}
			for _, r := range paths(w.cfg.Routes, w.cfg.Chain, v.chain) {
				todo := jobs(r, local, v.s)
				if w.ledger != nil {
					todo, err = w.ledger.track(r, local, v.s, todo)
					if errors.Is(err, errQueueFull) {
						warn("journal", err)
					} else if err != nil {
						return err
					}
				}
				limit := 1
				if w.cfg.Tx != nil && w.cfg.Tx.BatchSize > 1 {
					limit = w.cfg.Tx.BatchSize
					if w.ledger != nil && w.ledger.limit >= 0 {
						limit = min(limit, w.ledger.limit-len(w.ledger.Attempts))
					}
					orderJobs(todo)
				}
				for i, j := range todo {
					id := j.id()
					if w.ledger != nil {
						if w.ledger.failed {
							return errors.New("journal persistence failed")
						}
						if w.ledger.Pending != "" || len(w.ledger.Attempts) >= w.ledger.limit {
							break
						}
						if _, seen := w.ledger.Attempts[id]; seen {
							continue
						}
					}
					seen := state[id]
					if seen.done || time.Now().Before(seen.next) {
						continue
					}
					if group := blockJobs(todo[i:], state, limit, time.Now()); len(group) > 1 {
						err = w.attemptBlock(ctx, r, group)
						// The next header commits the event block. Keep the group intact
						// while waiting instead of racing the single-packet dispatcher.
						if errors.Is(err, ErrWait) || (err == nil && w.ledger == nil) {
							next := time.Now().Add(150 * time.Millisecond)
							for _, member := range group {
								state[member.id()] = mark{next: next, done: err == nil}
							}
							continue
						}
						if w.ledger != nil && w.ledger.failed {
							return errors.New("batch journal persistence failed")
						}
						if w.ledger != nil && w.ledger.Pending != "" {
							if err != nil {
								warn(v.chain+"/batch", err)
							}
							break
						}
						// No signature or reservation exists. Isolate a stale packet or
						// oversized batch by using the original single-packet path this pass.
						limit = 1
						if err != nil && !errors.Is(err, ErrDone) {
							warn(v.chain+"/batch", err)
						}
					}
					err = w.attempt(ctx, r, j)
					switch {
					case err == nil || errors.Is(err, ErrDone):
						state[id] = mark{time.Now(), true}
						if w.ledger != nil && (j.Kind != "timeout" || errors.Is(err, ErrDone)) {
							// Keep a submitted timeout until confirmation, not just CheckTx.
							delete(w.ledger.Queue, id)
							if err = w.ledger.save(); err != nil {
								return err
							}
						}
					case errors.Is(err, ErrWait):
						delay := 300 * time.Millisecond
						if j.Kind == "timeout" {
							delay = 10 * time.Second
						}
						state[id] = mark{time.Now().Add(delay), false}
					default:
						warn(v.chain+"/"+j.Kind, err)
						state[id] = mark{time.Now().Add(3 * time.Second), false}
					}
				}
			}
		}
		for id, m := range state {
			if time.Since(m.next) > 4*time.Hour {
				delete(state, id)
			}
		}
	}
}
