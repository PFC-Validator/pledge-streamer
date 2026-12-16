package comet38

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/PFC-Validator/pledge-streamer/adapters/comet38/votes"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	cjson "github.com/cometbft/cometbft/libs/json"
	"github.com/cometbft/cometbft/rpc/core"
	ct "github.com/cometbft/cometbft/rpc/core/types"
	rt "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	"github.com/cometbft/cometbft/types"
	"google.golang.org/protobuf/encoding/protowire"
)

// ServePledge2 runs inside the non-voting reader. No listener is opened
// before the node's chain ID, voting status and fork have been checked.
func ServePledge2(ctx context.Context, env *core.Environment, slug, dir string) error {
	if slug != ibc.Pledge2Slug {
		return errors.New("expected Pledge-2 reader")
	}
	return serveNative(ctx, env, ibc.Pledge2Chain, dir, false)
}

// ServeTestnet exposes an existing non-voting Provider or Osmosis testnet
// host. Pledge-2 requires its own slug check because its chain ID is shared.
func ServeTestnet(ctx context.Context, env *core.Environment, slug, dir string) error {
	if slug == ibc.Pledge2Chain {
		return errors.New("use ServePledge2 with the fork slug")
	}
	return serveNative(ctx, env, slug, dir, false)
}

// ServeObservedTestnet enables local vote telemetry after the same retained
// checkpoint validation as ServeTestnet. Requires an instrumented reader.
func ServeObservedTestnet(ctx context.Context, env *core.Environment, slug, dir string) error {
	if slug == ibc.Pledge2Chain {
		return errors.New("use ServePledge2 with the fork slug")
	}
	return serveNative(ctx, env, slug, dir, true)
}

func serveNative(ctx context.Context, env *core.Environment, chain, dir string, observe bool) error {
	if env == nil || env.StateStore == nil || env.BlockStore == nil || env.PubKey == nil || dir == "" {
		return errors.New("expected initialized non-voting reader and TLS directory")
	}
	// State sync can start beyond the compiled pin. Wait for an independently
	// witnessed, retained checkpoint without interrupting consensus startup.
	var p native.Profile
	var warned int64
	var pin *retainedPin
	var file string
	anchorDir := os.Getenv("PLEDGE_IBC_ANCHOR_DIR")
	if anchorDir != "" && !filepath.IsAbs(anchorDir) {
		return errors.New("absolute anchor directory required")
	}
	for {
		profile, err := native.Pinned(chain)
		if err != nil {
			return err
		}
		p = profile
		s, err := env.StateStore.Load()
		if err != nil {
			return err
		}
		if s.ChainID != "" && s.ChainID != p.Chain {
			return errors.New("wrong chain")
		}
		if s.LastBlockHeight >= p.Height && env.BlockStore.Height() >= p.Height {
			if s.ChainID != p.Chain || s.Validators == nil || s.Validators.HasAddress(env.PubKey.Address()) {
				return errors.New("wrong chain or voting peer")
			}
			anchor := env.BlockStore.LoadBlockMeta(p.Height)
			if anchor != nil && (anchor.Header.ChainID != p.Chain || anchor.Header.Height != p.Height || anchor.BlockID.Hash.String() != p.Hash) {
				return errors.New("wrong embedded chain checkpoint")
			}
			if anchorDir != "" && chain != ibc.Pledge2Chain {
				file = filepath.Join(anchorDir, chain+"-"+p.Hash+".json")
				// State sync may skip the original header. Never invent a receipt.
				_, statErr := os.Stat(file)
				if anchor != nil || statErr == nil {
					pin, err = loadPin(file, env, p, anchor != nil)
					if err != nil {
						return err
					}
					if err = pin.persist(file, env); err != nil {
						return err
					}
					break
				}
				if !os.IsNotExist(statErr) {
					return statErr
				}
			}
			if anchor != nil {
				break
			}
			if chain == ibc.Pledge2Chain {
				return errors.New("missing Pledge-2 fork checkpoint")
			}
			if warned != p.Height {
				log.Printf("embedded %s waiting for a retained checkpoint (missing %d, first retained %d)", chain, p.Height, env.BlockStore.Base())
				warned = p.Height
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(3 * time.Second):
		}
	}
	tls, err := native.TLS(dir, true)
	if err != nil {
		return err
	}
	if observe {
		monitor, err := votes.Start(ctx, env, chain, chain)
		if err != nil {
			return err
		}
		defer monitor.Close()
		stopViews, err := StartViews(ctx, env, chain, chain, nil)
		if err != nil {
			return err
		}
		defer stopViews()
	}
	var header []byte
	if pin != nil {
		header, err = cjson.Marshal(pin.Signed)
		if err != nil {
			return err
		}
	}
	srv := &http.Server{Addr: ":" + native.Port, TLSConfig: tls, Handler: nativeHandler(env, p, header), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 32 * time.Second, IdleTimeout: time.Minute}
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	var done chan error
	if pin != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		done = make(chan error, 1)
		go func() { err := pin.maintain(ctx, file, env); done <- err; srv.Close() }()
		err = srv.ListenAndServeTLS("", "")
		cancel()
		if persistErr := <-done; persistErr != nil {
			return persistErr
		}
	} else {
		err = srv.ListenAndServeTLS("", "")
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func nativeHandler(env *core.Environment, p native.Profile, header []byte) http.Handler {
	mux := http.NewServeMux()
	limit := make(chan struct{}, 8)
	mux.HandleFunc("POST "+p.Prefix+"{op}", func(w http.ResponseWriter, r *http.Request) {
		select {
		case limit <- struct{}{}:
			defer func() { <-limit }()
		default:
			http.Error(w, "busy", 503)
			return
		}
		var q native.Request
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 3<<20))
		dec.DisallowUnknownFields()
		if dec.Decode(&q) != nil || dec.Decode(new(any)) != io.EOF || q.Height < 0 || len(q.Data) > relayRequestLimit || r.Header.Get("Origin") != "" {
			http.Error(w, "invalid request", 400)
			return
		}
		if len(header) > 0 && q.Height == p.Height && r.PathValue("op") == "header" {
			w.Header().Set("Content-Type", "application/json")
			w.Write(header)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 27*time.Second)
		defer cancel()
		v, err := nativeCall(env, &rt.Context{HTTPReq: r.WithContext(ctx)}, r.PathValue("op"), q)
		if err != nil {
			http.Error(w, "native operation unavailable", 503)
			return
		}
		data, err := cjson.Marshal(v)
		if err != nil || len(data) > 16<<20 {
			http.Error(w, "invalid result", 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
	})
	return mux
}

func nativeCall(env *core.Environment, c *rt.Context, op string, q native.Request) (any, error) {
	var h *int64
	if q.Height > 0 {
		h = &q.Height
	}
	switch op {
	case "head":
		// Subscribe before checking the height so a concurrent commit cannot
		// get lost. A reconnect resumes from the last durable result height.
		if env.BlockStore.Height() <= q.Height {
			ctx, cancel := context.WithTimeout(c.Context(), 22*time.Second)
			defer cancel()
			id := fmt.Sprintf("streamer-ibc-%p", c)
			sub, err := env.EventBus.Subscribe(ctx, id, types.EventQueryNewBlock, 2)
			if err != nil {
				return nil, err
			}
			defer env.EventBus.UnsubscribeAll(context.Background(), id)
			if env.BlockStore.Height() <= q.Height {
				select {
				case <-sub.Out():
				case <-sub.Canceled():
				case <-ctx.Done():
				}
			}
		}
		return env.Commit(c, nil)
	case "header":
		return env.Commit(c, h)
	case "validators":
		if h != nil && q.Page >= 1 && q.Size >= 1 && q.Size <= 100 {
			return env.Validators(c, h, &q.Page, &q.Size)
		}
	case "results":
		if h != nil {
			return env.BlockResults(c, h)
		}
	case "sync":
		return env.Status(c)
	case "state":
		if len(q.Data) == 0 {
			break
		}
		switch q.Path {
		case "/store/ibc/key":
			if q.Prove && h == nil {
				break
			}
			return env.ABCIQuery(c, q.Path, q.Data, q.Height, q.Prove)
		case "/cosmos.auth.v1beta1.Query/AccountInfo", "/cosmos.tx.v1beta1.Service/Simulate", "/ibc.core.channel.v1.Query/PacketCommitments":
			if !q.Prove && h == nil {
				return env.ABCIQuery(c, q.Path, q.Data, 0, false)
			}
		}
	case "admit":
		// Direct in-process Comet method. It checks sync status and invokes
		// Mempool.CheckTx with a callback. No RPC client or private key here.
		if maintenanceTx(q.Data) {
			return env.BroadcastTxSync(c, types.Tx(q.Data))
		}
	case "receipt":
		if len(q.Data) != 32 || q.Height < 21 {
			break
		}
		for i := min(q.Height, env.BlockStore.Height()); i > q.Height-20; i-- {
			if err := c.Context().Err(); err != nil {
				return nil, err
			}
			block := env.BlockStore.LoadBlock(i)
			if block == nil {
				continue
			}
			for j, t := range block.Txs {
				if bytes.Equal(t.Hash(), q.Data) {
					res, err := env.BlockResults(c, &i)
					if err != nil || res == nil || len(res.TxsResults) <= j || res.TxsResults[j] == nil {
						return nil, errors.New("missing receipt")
					}
					return &ct.ResultTx{Hash: t.Hash(), Height: i, Index: uint32(j), Tx: t, TxResult: *res.TxsResults[j]}, nil
				}
			}
		}
	}
	return nil, errors.New("operation unavailable")
}

// Check only the protobuf envelope. The fee signer checks paths and fees,
// then the host application verifies signatures and runs its normal ante chain.
func maintenanceTx(raw []byte) bool {
	bodies, ok := fieldsOne(raw, 1)
	if !ok || len(bodies) != 1 {
		return false
	}
	msgs, ok := fieldsOne(bodies[0], 6)
	if !ok || len(msgs) == 0 {
		return false
	}
	for _, msg := range msgs {
		urls, ok := fieldsOne(msg, 1)
		if !ok || len(urls) != 1 {
			return false
		}
		switch string(urls[0]) {
		case "/ibc.core.client.v1.MsgUpdateClient", "/ibc.core.channel.v1.MsgRecvPacket", "/ibc.core.channel.v1.MsgAcknowledgement", "/ibc.core.channel.v1.MsgTimeout":
		default:
			return false
		}
	}
	return true
}
func fieldsOne(raw []byte, limit int) ([][]byte, bool) {
	var out [][]byte
	for len(raw) > 0 {
		num, kind, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil, false
		}
		raw = raw[n:]
		if num == 1 {
			if kind != protowire.BytesType || len(out) >= limit {
				return nil, false
			}
			v, n := protowire.ConsumeBytes(raw)
			if n < 0 {
				return nil, false
			}
			out = append(out, v)
			raw = raw[n:]
		} else {
			if kind == protowire.StartGroupType {
				return nil, false
			}
			n := protowire.ConsumeFieldValue(num, kind, raw)
			if n < 0 {
				return nil, false
			}
			raw = raw[n:]
		}
	}
	return out, true
}
