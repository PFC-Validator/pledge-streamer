package comet38

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"google.golang.org/protobuf/encoding/protowire"
	"io"
	"net/http"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	cjson "github.com/cometbft/cometbft/libs/json"
	"github.com/cometbft/cometbft/rpc/core"
	ct "github.com/cometbft/cometbft/rpc/core/types"
	rt "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	"github.com/cometbft/cometbft/types"
)

// ServePledge2 runs inside the non-voting reader. No listener is opened
// before the node's chain ID, voting status and fork have been checked.
func ServePledge2(ctx context.Context, env *core.Environment, slug, dir string) error {
	if slug != ibc.Pledge2Slug || env == nil || dir == "" {
		return errors.New("expected Pledge-2 reader")
	}
	s, err := env.StateStore.Load()
	if err != nil || s.ChainID != ibc.Pledge2Chain || s.Validators == nil || s.Validators.HasAddress(env.PubKey.Address()) {
		return errors.New("wrong chain or voting peer")
	}
	anchor := env.BlockStore.LoadBlockMeta(ibc.Pledge2Height)
	if anchor == nil || anchor.BlockID.Hash.String() != ibc.Pledge2Hash {
		return errors.New("wrong Pledge-2 fork")
	}
	tls, err := native.TLS(dir, true)
	if err != nil {
		return err
	}
	srv := &http.Server{Addr: ":" + native.Port, TLSConfig: tls, Handler: pledgeHandler(env), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 32 * time.Second, IdleTimeout: time.Minute}
	stop := context.AfterFunc(ctx, func() { srv.Close() })
	defer stop()
	err = srv.ListenAndServeTLS("", "")
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func pledgeHandler(env *core.Environment) http.Handler {
	mux := http.NewServeMux()
	limit := make(chan struct{}, 8)
	mux.HandleFunc("POST "+native.Prefix+"{op}", func(w http.ResponseWriter, r *http.Request) {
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
		ctx, cancel := context.WithTimeout(r.Context(), 27*time.Second)
		defer cancel()
		v, err := pledgeCall(env, &rt.Context{HTTPReq: r.WithContext(ctx)}, r.PathValue("op"), q)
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

func pledgeCall(env *core.Environment, c *rt.Context, op string, q native.Request) (any, error) {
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
			const id = "streamer-pledge2-relay"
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
