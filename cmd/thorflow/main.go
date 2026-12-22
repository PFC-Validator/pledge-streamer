// Command thorflow samples external mainnet nodes for a read-only operator feed.
package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	committedPort = flag.Int("committed-port", 0, "use local non-voting commit feed (8804), no external fallback")
	withPools     = flag.Bool("pools", false, "include pinned pool depths and fee parameters")
	lcd           = flag.String("lcd", "", "THORNode REST URL")
	comet         = flag.String("comet", "", "same THORNode Comet URL")
	eth           = flag.String("eth", "", "Ethereum JSON-RPC URL")
	btc           = flag.String("btc", "", "Bitcoin JSON-RPC URL")
	authDir       = flag.String("btc-auth-dir", "", "mounted Bitcoin RPC user and password files")
	auth          = flag.String("btc-auth", "", "file containing Bitcoin RPC user:password")
	listen        = flag.String("listen", "127.0.0.1:8820", "private listener")
	client        = http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	thorID        = regexp.MustCompile("^(0[xX])?[A-Fa-f0-9]{64}(-[0-9]+)?$|^[1-9A-HJ-NP-Za-km-z]{64,88}$")
	validID       = regexp.MustCompile("^[A-Fa-f0-9]{64}$")
)

type order struct {
	ID, Chain, Input, Target, Amount, Stage string
	Height                                  int64
	Interval                                int `json:",omitempty"`
	Slice, Quantity                         int
	Seen                                    time.Time `json:",omitzero"`
}
type snapshot struct {
	Time           time.Time
	Ready          time.Time
	NextStart      *time.Time
	Trigger        string
	StagesMS       map[string]int64
	Network        string
	HeadHash       string
	HeadTime       time.Time
	State          *state `json:",omitempty"`
	Height         int64
	Sources        map[string]string
	Chains         []string
	Orders         []order
	Blocks         int
	Covered        []int64
	BitcoinScanned uint64
}
type vault struct {
	Global                 bool `json:"global_trading_paused"`
	Chain, Address, Router string
	Halted                 bool
	Paused                 bool `json:"chain_trading_paused"`
}
type tracker struct {
	history  map[int64][]order
	watch    map[string]order
	pool     map[string]bool
	bitcoin  []order
	lastBTC  time.Time
	btcState string
	anchored bool
	btcVault string
	scanned  uint64
}

func request(url string, body any, out any) error {
	return readAt(url, body, out, 0)
}

func readAt(url string, body any, out any, height int64) error {
	var r io.Reader
	method := "GET"
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(data)
		method = "POST"
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if url == *btc && *authDir != "" {
		user, e1 := os.ReadFile(*authDir + "/user")
		pass, e2 := os.ReadFile(*authDir + "/password")
		if e1 != nil || e2 != nil || len(user) == 0 || len(pass) == 0 {
			return fmt.Errorf("missing RPC credentials")
		}
		req.SetBasicAuth(strings.TrimRight(string(user), "\r\n"), strings.TrimRight(string(pass), "\r\n"))
	} else if url == *btc && *auth != "" {
		raw, err := os.ReadFile(*auth)
		if err != nil {
			return err
		}
		user, pass, ok := strings.Cut(strings.TrimSpace(string(raw)), ":")
		if !ok {
			return fmt.Errorf("invalid auth")
		}
		req.SetBasicAuth(user, pass)
	}
	if height > 0 {
		req.Header.Set("X-Cosmos-Block-Height", strconv.FormatInt(height, 10))
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if height > 0 && res.Header.Get("Grpc-Metadata-X-Cosmos-Block-Height") != strconv.FormatInt(height, 10) {
		return fmt.Errorf("unverified REST height")
	}
	if res.StatusCode != 200 {
		return fmt.Errorf("HTTP %d", res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 16<<20+1))
	if err != nil || len(data) > 16<<20 {
		return fmt.Errorf("response incomplete")
	}
	return json.Unmarshal(data, out)
}
func (t *tracker) head(s *snapshot) string {
	var status struct {
		Result struct {
			Node struct{ Network string } `json:"node_info"`
			Sync struct {
				Hash     string    `json:"latest_block_hash"`
				Height   string    `json:"latest_block_height"`
				Time     time.Time `json:"latest_block_time"`
				Catching bool      `json:"catching_up"`
			} `json:"sync_info"`
		}
	}
	if request(*comet+"/status", nil, &status) != nil {
		return "unavailable"
	}
	if status.Result.Node.Network != "thorchain-1" {
		return "wrong network"
	}
	sync := status.Result.Sync
	if sync.Catching {
		return "syncing"
	}
	if d := time.Since(sync.Time); d > 30*time.Second || d < -10*time.Second {
		return "stale"
	}
	if !t.anchored {
		var block struct {
			Result struct {
				ID struct{ Hash string } `json:"block_id"`
			}
		}
		if request(*comet+"/block?height=29066003", nil, &block) != nil || block.Result.ID.Hash != "35161BBE1292B699149E641D4F568ED827C934DE3310E15AD75E4530173A5808" {
			return "anchor unverified"
		}
		var rest struct {
			ID struct{ Hash []byte } `json:"block_id"`
		}
		if request(*lcd+"/cosmos/base/tendermint/v1beta1/blocks/29066003", nil, &rest) != nil || !strings.EqualFold(hex.EncodeToString(rest.ID.Hash), block.Result.ID.Hash) {
			return "REST anchor unverified"
		}
		t.anchored = true
	}
	s.HeadTime, s.HeadHash = sync.Time, sync.Hash
	if !validID.MatchString(s.HeadHash) {
		return "invalid hash"
	}
	s.Height, _ = strconv.ParseInt(sync.Height, 10, 64)
	if s.Height < 29066003 {
		return "invalid height"
	}
	return "live"
}
func queue(s *snapshot) string {
	var rows []struct {
		Tx struct {
			ID, Chain string
			Coins     []struct{ Asset, Amount string }
		}
		Target   string `json:"target_asset"`
		Kind     string `json:"swap_type"`
		Quantity int    `json:"stream_quantity"`
		Interval int    `json:"stream_interval"`
	}
	if readAt(*lcd+"/thorchain/queue/swap", nil, &rows, s.Height) != nil {
		return "unavailable"
	}
	state := "live"
	for _, r := range rows {
		if len(r.Tx.Coins) != 1 || !thorID.MatchString(r.Tx.ID) || r.Target == "" {
			state = "partial"
			continue
		}
		stage := "Queued"
		if r.Kind == "limit" {
			stage = "Limit"
		}
		c := r.Tx.Coins[0]
		s.Orders = append(s.Orders, order{ID: r.Tx.ID, Chain: r.Tx.Chain, Input: c.Asset, Amount: units(c.Amount, 8), Target: r.Target, Quantity: r.Quantity, Interval: r.Interval, Stage: stage})
	}
	return state
}

type event struct {
	Type       string
	Attributes []struct{ Key, Value string }
}

func fills(events []event, h int64) []order {
	var rows []order
	// A double swap emits consecutive legs through RUNE. Keep the first input
	// and final output, never add the intermediate RUNE to incoming volume.
	for _, e := range events {
		if e.Type != "swap" {
			continue
		}
		a := map[string]string{}
		for _, kv := range e.Attributes {
			a[kv.Key] = kv.Value
		}
		amount, asset, ok := strings.Cut(a["coin"], " ")
		_, target, ok2 := strings.Cut(a["emit_asset"], " ")
		if !ok || !ok2 || !thorID.MatchString(a["id"]) {
			continue
		}
		count, _ := strconv.Atoi(a["streaming_swap_count"])
		q, _ := strconv.Atoi(a["streaming_swap_quantity"])
		if len(rows) > 0 {
			prev := &rows[len(rows)-1]
			if prev.ID == a["id"] && prev.Target == "THOR.RUNE" && asset == "THOR.RUNE" && prev.Slice == count {
				prev.Target = target
				continue
			}
		}
		rows = append(rows, order{ID: a["id"], Chain: a["chain"], Amount: units(amount, 8), Input: asset, Target: target, Stage: "Filled", Height: h, Slice: count, Quantity: q})
	}
	return rows
}

// Comet status can advance before FinalizeBlock results exist. A
// watchdog must never turn this interval into a partial decision.
func (t *tracker) loadFills(h int64) bool {
	var b struct {
		Result struct {
			Height string
			Events []event `json:"finalize_block_events"`
		}
	}
	height := strconv.FormatInt(h, 10)
	if request(*comet+"/block_results?height="+height, nil, &b) == nil && b.Result.Height == height {
		if t.history == nil {
			t.history = map[int64][]order{}
		}
		t.history[h] = fills(b.Result.Events, h)
		return true
	}
	return false
}
func (t *tracker) recent(s *snapshot) string {
	if t.history == nil {
		t.history = map[int64][]order{}
	}
	for h := range t.history {
		if h <= s.Height-20 || h > s.Height {
			delete(t.history, h)
		}
	}
	budget := 4
	for h := s.Height; h > s.Height-20; h-- {
		if _, ok := t.history[h]; !ok && budget > 0 {
			budget--
			t.loadFills(h)
		}
		if r, ok := t.history[h]; ok {
			s.Blocks++
			s.Covered = append(s.Covered, h)
			s.Orders = append(s.Orders, r...)
		}
	}
	if s.Blocks < 20 {
		return "partial"
	}
	return "live"
}
func (t *tracker) sample(previous string, trigger string, committed *commit) snapshot {
	s := snapshot{Network: "thorchain-1", Time: time.Now().UTC(), Sources: map[string]string{"BTC": "not configured", "ETH": "not configured", "Queue": "unavailable", "Fills": "unavailable"}}
	if committed != nil && t.anchored {
		s.Sources["THOR"] = "live"
		s.Height, s.HeadTime, s.HeadHash = committed.Height, committed.Time, committed.Hash
	} else {
		s.Sources["THOR"] = t.head(&s)
	}
	if s.Sources["THOR"] != "live" {
		return s
	}
	if s.HeadHash == previous {
		return snapshot{}
	}
	if (trigger == "watchdog" || trigger == "startup") && !t.loadFills(s.Height) {
		// A pending header wakes us immediately. In watchdog-only mode
		// retry on the next status tick, with stale data expiring downstream.
		return snapshot{}
	}
	s.Trigger = trigger
	s.Time = time.Now().UTC()
	// Independent reads all use the same verified height. Only the fills
	// routine owns history, and only the vault scan owns the BTC cache.
	var wg sync.WaitGroup
	q, h, pricing := snapshot{Height: s.Height}, snapshot{Height: s.Height}, snapshot{Height: s.Height}
	var queueState, fillState, poolState string
	var queueMS, fillsMS, poolsMS, vaultMS int64
	wg.Go(func() { start := time.Now(); queueState = queue(&q); queueMS = time.Since(start).Milliseconds() })
	wg.Go(func() { start := time.Now(); fillState = t.recent(&h); fillsMS = time.Since(start).Milliseconds() })
	if *withPools {
		wg.Go(func() {
			start := time.Now()
			poolState = readPools(&pricing)
			poolsMS = time.Since(start).Milliseconds()
		})
	}
	startCh := make(chan *time.Time, 1)
	go func(height int64) { startCh <- nextStart(height) }(s.Height)
	start := time.Now()
	if *eth != "" {
		s.Sources["ETH"] = "vault unavailable"
	}
	if *btc != "" {
		s.Sources["BTC"] = "vault unavailable"
	}
	var vs []vault
	if readAt(*lcd+"/thorchain/inbound_addresses", nil, &vs, s.Height) != nil || len(vs) == 0 {
		s.Sources["Vaults"] = "unavailable"
		vs = nil
	}
	var candidates []order
	for _, v := range vs {
		s.Chains = append(s.Chains, v.Chain)
		if v.Chain != "BTC" && v.Chain != "ETH" {
			continue
		}
		if v.Halted || v.Paused || v.Global {
			s.Sources[v.Chain] = "halted"
			continue
		}
		var r []order
		if v.Chain == "ETH" && *eth != "" {
			r, s.Sources["ETH"] = ethereum(v)
		}
		if v.Chain == "BTC" && *btc != "" {
			r, s.Sources["BTC"] = t.bitcoinPool(v)
		}
		candidates = append(candidates, r...)
	}
	vaultMS = time.Since(start).Milliseconds()
	wg.Wait()
	s.Sources["Queue"], s.Sources["Fills"] = queueState, fillState
	if *withPools {
		s.Sources["Pools"] = poolState
		s.State = pricing.State
	}
	s.Blocks, s.Covered, s.Orders = h.Blocks, h.Covered, append(q.Orders, h.Orders...)
	s.BitcoinScanned = t.scanned
	start = time.Now()
	t.track(&s, candidates)
	s.StagesMS = map[string]int64{"queue": queueMS, "fills": fillsMS, "pools": poolsMS, "vaults": vaultMS, "tracking": time.Since(start).Milliseconds()}
	select {
	case s.NextStart = <-startCh:
	case <-time.After(15 * time.Millisecond):
	}
	s.Ready = time.Now().UTC()
	return s
}
func main() {
	flag.Parse()
	if *lcd == "" || *comet == "" {
		log.Fatal("both -lcd and -comet required")
	}
	var current feed
	go func() {
		t := tracker{}
		if *committedPort != 0 {
			t.follow(&current, *committedPort)
			return
		}
		wake := make(chan struct{}, 1)
		go watchHeaders(*comet, wake)

		previous, trigger := "", "startup"
		for {
			s := t.sample(previous, trigger, nil)
			if s.Network != "" {
				data, _ := json.Marshal(s)
				current.publish(s.Height, data)
				previous = ""
				if s.Sources["THOR"] == "live" && s.Sources["Queue"] == "live" && s.Sources["Fills"] == "live" && (!*withPools || (s.State != nil && s.State.Reference > 0)) {
					previous = s.HeadHash
				}
			}
			// No status polling while the subscription is healthy.
			delay := 10 * time.Second
			if previous == "" || trigger == "watchdog" {
				delay = time.Second
			}
			select {
			case <-wake:
				trigger = "header"
			case <-time.After(delay):
				trigger = "watchdog"
			}
		}
	}()
	mux := http.NewServeMux()
	mux.Handle("GET /flow", &current)
	srv := http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 2 * time.Second, WriteTimeout: 15 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
