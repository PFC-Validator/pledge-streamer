package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/libs/protoio"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/p2p/conn"
	bc "github.com/cometbft/cometbft/proto/tendermint/blocksync"
	wire "github.com/cometbft/cometbft/proto/tendermint/p2p"
	cm "github.com/cometbft/cometbft/types"
	"github.com/cometbft/cometbft/version"
	"github.com/cosmos/gogoproto/proto"
)

// A block-sync-only peer has no validator key, application, transaction
// gossip or inbound socket. A peer's height is never a trust anchor.
const blockChannel = 0x40

type blockHint struct {
	block *cm.Block
	peer  string
}

func followBlocks(ctx context.Context, chain, address string, out chan<- blockHint) error {
	id, addr, _ := strings.Cut(address, "@")
	d := net.Dialer{Timeout: 7 * time.Second}
	raw, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer raw.Close()
	stop := context.AfterFunc(ctx, func() { raw.Close() })
	defer stop()
	if err = raw.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	key := ed25519.GenPrivKey()
	sc, err := conn.MakeSecretConnection(raw, key)
	if err != nil {
		return err
	}
	if string(p2p.PubKeyToID(sc.RemotePubKey())) != id {
		return errors.New("unexpected P2P identity")
	}
	info := p2p.DefaultNodeInfo{ProtocolVersion: p2p.ProtocolVersion{P2P: version.P2PProtocol, Block: version.BlockProtocol}, DefaultNodeID: p2p.PubKeyToID(key.PubKey()), Network: chain, Version: version.TMCoreSemVer, ListenAddr: "tcp://0.0.0.0:26656", Moniker: "streamer-ibc-only", Channels: []byte{blockChannel}, Other: p2p.DefaultNodeInfoOther{TxIndex: "off"}}
	if _, err = protoio.NewDelimitedWriter(sc).WriteMsg(info.ToProto()); err != nil {
		return err
	}
	var remote wire.DefaultNodeInfo
	if _, err = protoio.NewDelimitedReader(sc, p2p.MaxNodeInfoSize()).ReadMsg(&remote); err != nil {
		return err
	}
	if remote.Network != chain || remote.DefaultNodeID != id || remote.ProtocolVersion.Block != version.BlockProtocol || !bytes.Contains(remote.Channels, []byte{blockChannel}) {
		return errors.New("incompatible block-sync peer")
	}
	if err = raw.SetDeadline(time.Time{}); err != nil {
		return err
	}
	recv := make(chan proto.Message, 6)
	fail := make(chan error, 1)
	broken := func(e any) {
		select {
		case fail <- fmt.Errorf("block stream: %.150v", e):
		default:
		}
	}
	cfg := conn.DefaultMConnConfig()
	cfg.RecvRate = 16 << 20
	mc := conn.NewMConnectionWithConfig(sc, []*conn.ChannelDescriptor{{ID: blockChannel, Priority: 1, RecvMessageCapacity: 24 << 20, SendQueueCapacity: 4}}, func(_ byte, data []byte) {
		var envelope bc.Message
		if err := envelope.Unmarshal(data); err != nil {
			broken(err)
			return
		}
		m, err := envelope.Unwrap()
		if err != nil {
			broken(err)
			return
		}
		select {
		case recv <- m:
		default:
			broken("queue full")
		}
	}, broken, cfg)
	mc.SetLogger(log.NewNopLogger())
	if err = mc.Start(); err != nil {
		return err
	}
	defer mc.Stop()
	send := func(m p2p.Wrapper) error {
		b, e := proto.Marshal(m.Wrap())
		if e != nil || !mc.TrySend(blockChannel, b) {
			return errors.New("block-sync send failed")
		}
		return nil
	}
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	last := time.Now()
	var wanted, seen int64
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e := <-fail:
			return e
		case <-tick.C:
			if time.Since(last) > 35*time.Second {
				return errors.New("block-sync peer stale")
			}
			if err = send(&bc.StatusRequest{}); err != nil {
				return err
			}
		case msg := <-recv:
			switch m := msg.(type) {
			case *bc.StatusRequest:
				if err = send(&bc.StatusResponse{}); err != nil {
					return err
				}
			case *bc.StatusResponse:
				if m.Height > seen && wanted == 0 {
					wanted = m.Height
					if err = send(&bc.BlockRequest{Height: wanted}); err != nil {
						return err
					}
				}
			case *bc.NoBlockResponse:
				return errors.New("peer missing announced block")
			case *bc.BlockResponse:
				if m.Block == nil || wanted < 1 || m.Block.Header.Height != wanted || m.Block.Header.ChainID != chain {
					return errors.New("unexpected P2P block")
				}
				b, e := cm.BlockFromProto(m.Block)
				if e != nil {
					return e
				}
				last = time.Now()
				seen = wanted
				wanted = 0
				select {
				case out <- blockHint{b, id}:
				case <-ctx.Done():
					return ctx.Err()
				default:
				}
			}
		}
	}
}
