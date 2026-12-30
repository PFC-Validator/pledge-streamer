package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	relay "github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	abci "github.com/cometbft/cometbft/abci/types"
	cb "github.com/cometbft/cometbft/libs/bytes"
	rpc "github.com/cometbft/cometbft/rpc/client/http"
	core "github.com/cometbft/cometbft/rpc/core/types"
	codec "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
	tm "github.com/cosmos/ibc-go/v8/modules/light-clients/07-tendermint"
)

type backend interface {
	relay.Source
	tx.RPC
	ABCIQuery(context.Context, string, cb.HexBytes) (*core.ResultABCIQuery, error)
}

type node struct {
	backend
	remote   *rpc.HTTP
	cutover  native.Profile
	embedded *relay.Embedded
	config   tx.Config
	dir      string
	mu       sync.RWMutex
	last     time.Time
}

func (n *node) notify(s ibc.Snapshot, wake chan<- ibc.Event) {
	n.mu.Lock()
	n.last = time.Now()
	n.mu.Unlock()
	if s.Chain == o && len(s.Blocks) == 0 && len(wake) == 0 {
		select {
		case wake <- ibc.Event{Kind: "verified-osmo-head"}:
		default:
		}
	}
	if len(s.Blocks) == 0 {
		return
	}
	for _, ev := range s.Events {
		if _, active := networks[p]; !active && (ev.Src.Chain == p || ev.Dst.Chain == p) {
			continue
		}
		if ev.Height == s.Blocks[len(s.Blocks)-1].Height && (ev.Kind == ibc.Send || ev.Kind == ibc.WriteAck) {
			select {
			case wake <- ev:
			default:
			}
		}
	}
}

func (n *node) fresh() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return time.Since(n.last) < time.Minute
}

type fleet struct {
	nodes  map[string]*node
	wake   chan ibc.Event
	live   bool
	mu     sync.Mutex
	state  map[string]health
	primed map[path]bool
}
type health struct {
	Chain, Client, Peer, Channel, Address, Error, LastTx string
	ClientHeight, CutoverHeight                          uint64
	Checked, Expires, Refresh                            time.Time
	Pending                                              int
}
type journal struct {
	ID, Address string
	Tx          tx.Result
	At          time.Time
}

func (n *node) file(id string) string { return filepath.Join(n.dir, n.config.ChainID+"-"+id+".json") }

func save(file string, v any) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	f, e := os.CreateTemp(filepath.Dir(file), ".journal")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if _, e = f.Write(b); e == nil {
		e = f.Sync()
	}
	if cerr := f.Close(); e == nil {
		e = cerr
	}
	if e != nil {
		return e
	}
	if e = os.Rename(f.Name(), file); e != nil {
		return e
	}
	d, e := os.Open(filepath.Dir(file))
	if e != nil {
		return e
	}
	defer d.Close()
	return d.Sync()
}

func (n *node) settle(ctx context.Context) error {
	file := n.file("pending")
	b, e := os.ReadFile(file)
	if os.IsNotExist(e) {
		return nil
	}
	var j journal
	if e != nil || json.Unmarshal(b, &j) != nil || j.Address != n.config.Address || len(j.Tx.Hash) != 64 || j.Tx.TimeoutHeight == 0 {
		return errors.New("invalid signer journal")
	}
	hash, e := hex.DecodeString(j.Tx.Hash)
	if e != nil {
		return e
	}
	var r *core.ResultTx
	if n.embedded != nil {
		r, e = n.embedded.Receipt(ctx, hash, j.Tx.TimeoutHeight)
	} else {
		r, e = n.remote.Tx(ctx, hash, false)
	}
	if e != nil || r == nil {
		tip, err := n.Commit(ctx, nil)
		if err != nil {
			return err
		}
		if tip.ChainID != n.config.ChainID || tip.Height <= int64(j.Tx.TimeoutHeight)+2 {
			return errors.New("awaiting inclusion")
		}
		log.Printf("%s validity window closed for %s, rechecking state", j.ID, j.Tx.Hash)
	} else {
		if !bytes.Equal(r.Tx.Hash(), hash) || r.Height < 1 {
			return errors.New("wrong receipt")
		}
		if r.TxResult.Code != 0 {
			log.Printf("%s failed code=%d", j.ID, r.TxResult.Code)
		} else {
			log.Printf("committed %s %s height=%d hash=%s fee=%s", n.config.ChainID, j.ID, r.Height, j.Tx.Hash, j.Tx.Fee)
			if err := save(n.file("last-"+j.ID), j); err != nil {
				return err
			}
		}
	}
	return os.Rename(file, n.file("previous"))
}

func (n *node) send(ctx context.Context, id string, msgs []sdk.Msg) error {
	if !n.config.Broadcast {
		return nil
	}
	if err := n.settle(ctx); err != nil {
		return err
	}
	var prev journal
	if b, e := os.ReadFile(n.file("previous")); e == nil && json.Unmarshal(b, &prev) == nil && prev.ID == id && time.Since(prev.At) < 2*time.Minute {
		return errors.New("transaction cooldown")
	}
	_, err := tx.SubmitMaintenance(ctx, n, n.config, msgs, func(r tx.Result) error {
		return save(n.file("pending"), journal{id, n.config.Address, r, time.Now()})
	})
	if err != nil {
		return err
	}
	for i := 0; i < 15; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
		if e := n.settle(ctx); e == nil {
			return nil
		}
	}
	return errors.New("pending confirmation")
}

func (n *node) state(ctx context.Context, key []byte, url string, v interface{ Unmarshal([]byte) error }) error {
	q, e := n.ABCIQuery(ctx, "/store/ibc/key", key)
	if e != nil {
		return e
	}
	var a codec.Any
	if q.Response.Code != 0 || !bytes.Equal(q.Response.Key, key) || a.Unmarshal(q.Response.Value) != nil || a.TypeUrl != "/ibc.lightclients.tendermint.v1."+url {
		return errors.New("missing " + url)
	}
	return v.Unmarshal(a.Value)
}

// A fresh state sync may have no validator history at the counterparty's
// currently trusted height. Use the old source while it still has that history.
// A compiled default alone never authorizes an early update.
func (n *node) prepareCutover(pin native.Profile) error {
	base, err := native.ForChain(n.config.ChainID)
	if err != nil || n.embedded != nil || n.remote == nil || pin.Chain != base.Chain || pin.Chain == p || pin.Height < base.Height {
		return errors.New("expected matching light source for cutover")
	}
	if pin.Height > base.Height {
		n.cutover = pin
	}
	return nil
}

// The fleet loop serializes all refresh and submission decisions. Limit the
// early exception to one submission attempt per directed path per process.
// Ordinary scheduled updates remain eligible even after an early failure.
func (d *fleet) reservePrime(r path) error {
	if d.primed == nil {
		d.primed = map[path]bool{}
	}
	if d.primed[r] {
		return errors.New("early refresh already attempted, check client and receipt")
	}
	d.primed[r] = true
	return nil
}

func (n *node) verifyCutover(ctx context.Context, tip int64) error {
	pin := n.cutover
	if pin.Height < 1 || tip < pin.Height {
		return errors.New("waiting for reader checkpoint")
	}
	height := pin.Height
	anchor, err := n.Commit(ctx, &height)
	if err != nil {
		return err
	}
	if anchor == nil || anchor.Header == nil || anchor.Commit == nil || anchor.Height != pin.Height || anchor.SignedHeader.ValidateBasic(pin.Chain) != nil || anchor.Header.Hash().String() != pin.Hash || anchor.Commit.BlockID.Hash.String() != pin.Hash {
		return errors.New("cutover checkpoint mismatch")
	}
	return nil
}

func (d *fleet) refresh(ctx context.Context, r path, s *health) error {
	n, peer := d.nodes[r.a.chain], d.nodes[r.b.chain]
	var cs tm.ClientState
	var cons tm.ConsensusState
	if e := n.state(ctx, host.FullClientStateKey(r.a.client), "ClientState", &cs); e != nil {
		return e
	}
	if cs.ChainId != r.b.chain || !cs.FrozenHeight.IsZero() || cs.Validate() != nil {
		return errors.New("wrong or frozen client")
	}
	s.ClientHeight = cs.LatestHeight.RevisionHeight
	s.CutoverHeight = uint64(peer.cutover.Height)
	if e := n.state(ctx, host.FullConsensusStateKey(r.a.client, cs.LatestHeight), "ConsensusState", &cons); e != nil {
		return e
	}
	s.Expires = cons.Timestamp.Add(cs.TrustingPeriod)
	s.Refresh = cons.Timestamp.Add(min(cs.TrustingPeriod/3, 24*time.Hour))
	if !time.Now().Before(s.Expires) {
		return errors.New("expired client")
	}
	early := false
	var last journal
	b, e := os.ReadFile(n.file("last-" + r.a.client))
	if e == nil {
		if json.Unmarshal(b, &last) != nil {
			return errors.New("invalid refresh receipt")
		}
		s.LastTx = last.Tx.Hash
		if time.Now().Before(s.Refresh) {
			if s.ClientHeight >= s.CutoverHeight {
				return nil
			}
			early = true
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	if !d.live {
		return nil
	}
	top, e := peer.Commit(ctx, nil)
	if e != nil {
		return e
	}
	if top.Height <= int64(cs.LatestHeight.RevisionHeight) || time.Since(top.Time) > time.Minute {
		return errors.New("waiting for newer header")
	}
	if early {
		if err := peer.verifyCutover(ctx, top.Height); err != nil {
			return err
		}
	}
	msgs, root, e := light.Update(ctx, peer, n, r.b.chain, r.a.chain, r.a.client, cl.NewHeight(cl.ParseChainID(r.b.chain), uint64(top.Height)), n.config.Address)
	if e != nil {
		return e
	}
	if !bytes.Equal(root, top.AppHash) {
		return errors.New("header mismatch")
	}
	if len(msgs) == 0 {
		return nil
	}
	if early {
		if err := d.reservePrime(r); err != nil {
			return err
		}
	}
	return n.send(ctx, r.a.client, msgs)
}

// Indexed transaction events are hints only. Prepare verifies commitments
// and proof roots, including when a peer has discarded block_results.
type indexed struct {
	*node
	res *core.ResultBlockResults
}

func (i indexed) BlockResults(ctx context.Context, height *int64) (*core.ResultBlockResults, error) {
	if height != nil && i.res != nil && i.res.Height == *height {
		return i.res, nil
	}
	return i.node.BlockResults(ctx, height)
}

func (n *node) find(ctx context.Context, hint ibc.Event) (indexed, ibc.Event, error) {
	if n.embedded != nil {
		ev, err := n.embedded.FindCommitted(ctx, hint)
		return indexed{node: n}, ev, err
	}
	key, value := "packet_src_channel", hint.Src.Channel
	if hint.Kind == ibc.WriteAck {
		key = "packet_dst_channel"
		value = hint.Dst.Channel
	}
	query := fmt.Sprintf("%s.%s='%s'", hint.Kind, key, value)
	size := 50
	for page := 1; page <= 20; page++ {
		result, e := n.remote.TxSearch(ctx, query, false, &page, &size, "desc")
		if e != nil {
			return indexed{}, hint, e
		}
		for _, t := range result.Txs {
			if t.TxResult.Code != 0 {
				continue
			}
			for _, ev := range t.TxResult.Events {
				if ev.Type != hint.Kind {
					continue
				}
				a := map[string]string{}
				for _, v := range ev.Attributes {
					a[v.Key] = v.Value
				}
				if a["packet_sequence"] == hint.Sequence && a["packet_src_channel"] == hint.Src.Channel && a["packet_dst_channel"] == hint.Dst.Channel {
					hint.Height = t.Height
					return indexed{n, &core.ResultBlockResults{Height: t.Height, TxsResults: []*abci.ExecTxResult{&t.TxResult}}}, hint, nil
				}
			}
		}
		if page*size >= result.TotalCount {
			break
		}
	}
	return indexed{}, hint, errors.New("packet event unavailable in transaction index")
}

func (d *fleet) handle(ctx context.Context, ev ibc.Event) error {
	a, b := d.nodes[ev.Src.Chain], d.nodes[ev.Dst.Chain]
	if a == nil || b == nil || !a.fresh() || !b.fresh() {
		return errors.New("reader unavailable")
	}
	actor, peer, local, remote, kind := b, a, ev.Dst, ev.Src, "recv"
	if ev.Kind == ibc.WriteAck {
		actor, peer, local, remote, kind = a, b, ev.Src, ev.Dst, "ack"
	}
	source, ev, e := peer.find(ctx, ev)
	if errors.Is(e, relay.ErrWait) {
		return nil
	}
	if e != nil {
		return e
	}
	msgs, e := relay.Prepare(ctx, actor, source, local, remote, relay.Job{Kind: kind, Hint: ev}, actor.config.Address)
	if kind == "recv" && errors.Is(e, relay.ErrDone) {
		actor = a
		kind = "timeout"
		msgs, e = relay.Prepare(ctx, source, b, remote, local, relay.Job{Kind: kind, Hint: ev}, a.config.Address)
	}
	if errors.Is(e, relay.ErrDone) || errors.Is(e, relay.ErrWait) {
		return nil
	}
	if e != nil {
		return e
	}
	return actor.send(ctx, kind+"-"+ev.Src.Channel+"-"+ev.Dst.Channel+"-"+ev.Sequence, msgs)
}

func (d *fleet) recoverPackets(ctx context.Context, r path, s *health) error {
	a, b := d.nodes[r.a.chain], d.nodes[r.b.chain]
	req := ch.QueryPacketCommitmentsRequest{PortId: "transfer", ChannelId: r.a.channel}
	raw, _ := req.Marshal()
	res, e := a.ABCIQuery(ctx, "/ibc.core.channel.v1.Query/PacketCommitments", raw)
	if e != nil {
		return e
	}
	var outstanding ch.QueryPacketCommitmentsResponse
	if res.Response.Code != 0 || outstanding.Unmarshal(res.Response.Value) != nil {
		return errors.New("commitment query failed")
	}
	s.Pending = len(outstanding.Commitments)
	var out error
	for _, v := range outstanding.Commitments {
		if v.PortId != "transfer" || v.ChannelId != r.a.channel || v.Sequence == 0 {
			return errors.New("invalid packet commitment")
		}
		q, e := b.ABCIQuery(ctx, "/store/ibc/key", host.PacketAcknowledgementKey("transfer", r.b.channel, v.Sequence))
		if e != nil {
			return e
		}
		if q.Response.Code != 0 {
			return errors.New("ack lookup failed")
		}
		kind := ibc.Send
		if len(q.Response.Value) > 0 {
			kind = ibc.WriteAck
		}
		if e = d.handle(ctx, ibc.Event{Kind: kind, Src: r.a.id(), Dst: r.b.id(), Sequence: strconv.FormatUint(v.Sequence, 10)}); e != nil {
			out = e
		}
	}
	return out
}

func (d *fleet) scan(ctx context.Context, r path) {
	key := r.a.chain + "/" + r.a.channel
	s := health{Chain: r.a.chain, Channel: r.a.channel, Peer: r.b.chain, Client: r.a.client, Address: d.nodes[r.a.chain].config.Address, Checked: time.Now()}
	defer func() { d.mu.Lock(); d.state[key] = s; d.mu.Unlock() }()
	if !d.nodes[r.a.chain].fresh() || !d.nodes[r.b.chain].fresh() {
		s.Error = "waiting for verified blocks"
		return
	}
	run, cancel := context.WithTimeout(ctx, 75*time.Second)
	defer cancel()
	e := d.refresh(run, r, &s)
	if err := d.recoverPackets(run, r, &s); err != nil {
		e = errors.Join(e, err)
	}
	if e != nil {
		s.Error = e.Error()
		log.Printf("%s deferred: %.255s", key, e)
	}
}

func (d *fleet) run(ctx context.Context) error {
	d.state = map[string]health{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		defer d.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"live": d.live, "paths": d.state})
	})
	srv := http.Server{Addr: "127.0.0.1:8874", Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 4 * time.Second}
	errs := make(chan error, 1)
	go func() { errs <- srv.ListenAndServe() }()
	defer srv.Close()
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case e := <-errs:
			return e
		case ev := <-d.wake:
			if ev.Kind == "verified-osmo-head" {
				for _, r := range lanes(o) {
					if d.nodes[r.b.chain].fresh() {
						run, cancel := context.WithTimeout(ctx, 25*time.Second)
						if e := d.recoverPackets(run, r, &health{}); e != nil {
							log.Printf("commitment check: %.180s", e)
						}
						cancel()
					}
				}
				continue
			}
			run, cancel := context.WithTimeout(ctx, 45*time.Second)
			e := d.handle(run, ev)
			cancel()
			if e != nil {
				log.Printf("event deferred: %.255s", e)
			}
		case <-timer.C:
			for _, r := range paths {
				d.scan(ctx, r)
				d.scan(ctx, path{r.b, r.a})
			}
			timer.Reset(30 * time.Second)
		}
	}
}
