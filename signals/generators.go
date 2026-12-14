package signals

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PFC-Validator/pledge-streamer/extensions"
	"github.com/PFC-Validator/pledge-streamer/inputs"
)

// LocalQuery is chosen by the operator. Wasm cannot manufacture ABCI requests.
type LocalQuery struct {
	Name     string          `json:"name"`
	Contract string          `json:"contract,omitempty"`
	Msg      json.RawMessage `json:"msg,omitempty"`
	Path     string          `json:"path,omitempty"`
	Data     []byte          `json:"data,omitempty"`
}
type LocalRead func(ctx context.Context, height int64, hash string, q LocalQuery) (json.RawMessage, error)
type Identity struct {
	Lane        string `json:"lane"`
	Chain       string `json:"chain_id"`
	Incarnation int    `json:"incarnation"`
}
type manifest struct {
	Identity
	Schema  int      `json:"schema"`
	Primary string   `json:"primary"`
	Modules []module `json:"modules"`
}
type module struct {
	Stream  string        `json:"stream,omitempty"`
	Name    string        `json:"name"`
	Version int           `json:"version"`
	Path    string        `json:"path"`
	SHA     string        `json:"sha256"`
	Local   []LocalQuery  `json:"local,omitempty"`
	Inputs  inputs.Config `json:"inputs,omitempty"`
}
type sample struct {
	header         json.RawMessage
	sequence       int64
	txHash         string
	tx             []byte
	txs            [][]byte
	ingressDropped uint64
	height         int64
	hash, source   string
	at             time.Time
	results        json.RawMessage
}
type generator struct {
	module
	vm       *extensions.Observer
	provider *inputs.Provider
	feed     Feed
	pending  chan sample
	dropped  atomic.Uint64
}
type generators struct {
	head atomic.Pointer[tip]
	Identity
	local   LocalRead
	primary *generator
	all     []*generator
	stop    context.CancelFunc
	wg      sync.WaitGroup
}

var moduleName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,47}$`)
var queryPath = regexp.MustCompile(`^/[A-Za-z][A-Za-z0-9_.]*[.]Query/[A-Za-z][A-Za-z0-9_]*$`)

func strictJSON(b []byte, out any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if !json.Valid(b) {
		return errors.New("invalid JSON")
	}
	return d.Decode(out)
}

// Configure installs a manifest before publishing committed blocks.
func (f *Feed) Configure(ctx context.Context, path string, id Identity, local LocalRead) error {
	return f.ConfigureHost(ctx, path, id, local, false)
}

// ConfigureHost also accepts tentative subscriptions on an embedded host.
func (f *Feed) ConfigureHost(ctx context.Context, path string, id Identity, local LocalRead, admissions bool) error {
	if path == "" {
		return nil
	}
	if f.plugins != nil {
		return errors.New("already configured")
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, (256<<10)+1))
	var cfg manifest
	if err != nil || len(raw) > 256<<10 || strictJSON(raw, &cfg) != nil || cfg.Schema != 1 || cfg.Identity != id || id.Chain == "" || id.Lane == "" || id.Incarnation < 1 || len(cfg.Modules) < 1 || len(cfg.Modules) > 8 {
		return errors.New("invalid signal manifest or chain identity")
	}
	run, stop := context.WithCancel(ctx)
	set := &generators{Identity: id, local: local, stop: stop}
	defer func() {
		if f.plugins == nil {
			set.close()
		}
	}()
	names := map[string]bool{}
	for _, m := range cfg.Modules {
		if !moduleName.MatchString(m.Name) || names[m.Name] || m.Version < 1 || !filepath.IsAbs(m.Path) || len(m.Local) > 4 || len(m.Local) > 0 && local == nil {
			return errors.New("invalid signal module or unavailable local state")
		}
		if m.Stream == "" {
			m.Stream = "block"
		}
		depth := 1
		switch m.Stream {
		case "mempool":
			if !admissions || m.Name == cfg.Primary {
				return errors.New("mempool requires an admission hook and a dedicated feed")
			}
			depth = 8
		case "transactions", "block":
		default:
			return errors.New("unknown signal stream")
		}
		names[m.Name] = true
		seen := map[string]bool{}
		for _, q := range m.Local {
			smart := q.Contract != "" && len(q.Contract) <= 128 && len(q.Msg) > 0 && q.Msg[0] == '{' && q.Path == "" && q.Data == nil
			proto := queryPath.MatchString(q.Path) && q.Contract == "" && q.Msg == nil
			if !moduleName.MatchString(q.Name) || seen[q.Name] || (!smart && !proto) || len(q.Data)+len(q.Msg) > 16<<10 {
				return errors.New("invalid local read declaration")
			}
			seen[q.Name] = true
		}
		m.SHA = strings.ToLower(m.SHA)
		vm, err := extensions.NewObserver(ctx, m.Path, m.SHA)
		if err != nil {
			return fmt.Errorf("generator %s: %w", m.Name, err)
		}
		p, err := inputs.New(ctx, m.Inputs)
		if err != nil {
			vm.Close(context.Background())
			return fmt.Errorf("generator %s inputs: %w", m.Name, err)
		}
		g := &generator{module: m, vm: vm, provider: p, pending: make(chan sample, depth)}
		set.all = append(set.all, g)
		if m.Name == cfg.Primary {
			set.primary = g
		}
	}
	if set.primary == nil && cfg.Primary != "" {
		return errors.New("signal manifest requires a primary module")
	}
	f.plugins = set
	for _, g := range set.all {
		set.wg.Go(func() { _ = g.provider.Run(run) })
		set.wg.Go(func() {
			for run.Err() == nil {
				select {
				case <-run.Done():
					return
				case s := <-g.pending:
					set.process(run, g, s)
				}
			}
		})
	}
	return nil
}

func (f *Feed) Close() {
	if f.plugins != nil {
		f.plugins.close()
	}
}
func (s *generators) close() {
	s.stop()
	s.wg.Wait()
	for _, g := range s.all {
		g.provider.Close()
		_ = g.vm.Close(context.Background())
	}
}
func (f *Feed) HasPrimary() bool { return f.plugins != nil && f.plugins.primary != nil }
func (f *Feed) Supports(chain string) bool {
	if f.plugins != nil {
		return f.plugins.Chain == chain
	}
	return (f.detector != nil || f.ibc != nil) && chain == f.chain
}
func (s *generators) publish(chain string, v sample) {
	if chain != s.Chain || v.height < 1 {
		return
	}
	if v.source != "fill" {
		s.head.Store(&tip{v.height, v.hash})
	}
	if len(v.results) > maxResults {
		v.results = nil
	} else {
		v.results = bytes.Clone(v.results)
	}
	for _, g := range s.all {
		if g.Stream == "mempool" {
			continue
		}
		// Never queue a backlog behind the live head.
		select {
		case <-g.pending:
			g.dropped.Add(1)
		default:
		}
		select {
		case g.pending <- v:
		default:
			g.dropped.Add(1)
		}
	}
}

func (s *generators) process(ctx context.Context, g *generator, v sample) {
	start := time.Now()
	x := Frame{Lane: s.Lane, Incarnation: s.Incarnation, Stream: g.Stream, Sequence: v.sequence, Tentative: v.sequence > 0, TxHash: v.txHash, IngressDropped: v.ingressDropped, Chain: s.Chain, Height: v.height, Hash: v.hash, Source: v.source, Received: v.at.UTC(), Generator: g.Name, Version: g.Version, CodeSHA: g.SHA, Dropped: g.dropped.Load()}
	run, cancel := context.WithTimeout(ctx, extensions.EvaluationTimeout+250*time.Millisecond)
	defer cancel()
	x.Items, x.InputSHA, x.Error = s.evaluate(run, g, v)
	g.feed.store(x, start)
}
func (s *generators) evaluate(ctx context.Context, g *generator, v sample) (json.RawMessage, string, string) {
	if v.source == "fill" {
		return nil, "", "historical_input"
	}
	hash, e := hex.DecodeString(v.hash)
	if g.Stream == "mempool" {
		if v.hash != "" && (e != nil || len(hash) != 32) || len(g.Local) > 0 && v.hash == "" {
			return nil, "", "local_state_unavailable"
		}
	} else if e != nil || len(hash) != 32 || len(v.results) == 0 || v.results[0] != '{' || !json.Valid(v.results) {
		return nil, "", "invalid_sample"
	}
	sources, err := g.provider.Snapshot(v.height, v.at)
	if err != nil {
		return nil, "", "sources_unavailable"
	}
	values := map[string]json.RawMessage{}
	for _, q := range g.Local {
		data, err := s.local(ctx, v.height, v.hash, q)
		if err != nil || len(data) > 64<<10 || !json.Valid(data) || bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
			return nil, "", "local_state_unavailable"
		}
		values[q.Name] = data
	}
	env := map[string]any{"schema": 1, "stream": g.Stream, "kind": "signal", "lane": s.Lane, "incarnation": s.Incarnation, "chain_id": s.Chain, "height": v.height, "block_hash": v.hash, "block_results": v.results, "local": values, "sources": sources, "name": g.Name, "version": g.Version, "code_sha256": g.SHA}
	switch g.Stream {
	case "mempool":
		delete(env, "block_results")
		env["pending"] = map[string]any{"sequence": v.sequence, "tentative": true, "hash": v.txHash, "tx": v.tx, "ingress_dropped": v.ingressDropped}
	case "transactions":
		var check struct {
			Txs []json.RawMessage `json:"txs_results"`
		}
		if v.txs == nil || json.Unmarshal(v.results, &check) != nil || len(check.Txs) != len(v.txs) {
			return nil, "", "invalid_transactions"
		}
		env["transactions"] = v.txs
	}
	if len(v.header) > 0 {
		env["header"] = v.header
	}
	input, err := json.Marshal(env)
	if err != nil || len(input) > 8<<20 {
		return nil, "", "invalid_sample"
	}
	sum := sha256.Sum256(input)
	digest := hex.EncodeToString(sum[:])
	raw, err := g.vm.Eval(ctx, input)
	if err != nil || ctx.Err() != nil {
		return nil, digest, "evaluation_failed"
	}
	var out struct {
		Signals []json.RawMessage `json:"signals"`
	}
	if strictJSON(raw, &out) != nil || out.Signals == nil || len(out.Signals) > 128 {
		return nil, digest, "invalid_output"
	}
	for _, item := range out.Signals {
		if len(item) == 0 || item[0] != '{' {
			return nil, digest, "invalid_output"
		}
	}
	data, _ := json.Marshal(out.Signals)
	return data, digest, ""
}
func (s *generators) register(m *http.ServeMux) {
	m.HandleFunc("GET /generators", s.directory)
	if s.primary != nil {
		s.primary.feed.Register(m)
	}
	for _, g := range s.all {
		sub := http.NewServeMux()
		g.feed.Register(sub)
		prefix := "/generators/" + g.Name
		m.Handle(prefix+"/", http.StripPrefix(prefix, sub))
	}
}
