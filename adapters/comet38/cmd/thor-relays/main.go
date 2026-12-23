// Passive Comet gossip receiver. The only application message sent is the
// reader's height on the state channel. No votes, proposals or transactions.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/cometbft/cometbft/crypto/ed25519"
	cmtlog "github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/libs/protoio"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/p2p/conn"
	cs "github.com/cometbft/cometbft/proto/tendermint/consensus"
	mp "github.com/cometbft/cometbft/proto/tendermint/mempool"
	wire "github.com/cometbft/cometbft/proto/tendermint/p2p"
	"github.com/cometbft/cometbft/version"
	"github.com/cosmos/gogoproto/proto"
)

const (
	state  = 0x20
	gossip = 0x30
	chain  = "thorchain-1"
)

type head struct {
	Height int64
	Round  int32
}
type event struct {
	Node  string
	At    time.Time
	NS    int64
	Kind  string
	Error string   `json:",omitempty"`
	Txs   [][]byte `json:",omitempty"`
}

var epoch = time.Now()
var out = make(chan event, 256)

func observation(node, kind string) event {
	t := time.Now()
	return event{Node: node, Kind: kind, At: t.UTC(), NS: t.Sub(epoch).Nanoseconds()}
}

func handshake(c net.Conn, key ed25519.PrivKey, id string) (net.Conn, error) {
	if err := c.SetDeadline(time.Now().Add(6 * time.Second)); err != nil {
		return nil, err
	}
	sc, err := conn.MakeSecretConnection(c, key)
	if err != nil {
		return nil, err
	}
	if string(p2p.PubKeyToID(sc.RemotePubKey())) != id {
		return nil, errors.New("unexpected peer key")
	}
	info := p2p.DefaultNodeInfo{
		ProtocolVersion: p2p.ProtocolVersion{P2P: version.P2PProtocol, Block: version.BlockProtocol},
		DefaultNodeID:   p2p.PubKeyToID(key.PubKey()), ListenAddr: "tcp://127.0.0.1:27146",
		Network: chain, Version: version.TMCoreSemVer, Channels: []byte{state, gossip}, Moniker: "thor-paper-observer",
	}
	sent := make(chan error, 1)
	go func() { _, err := protoio.NewDelimitedWriter(sc).WriteMsg(info.ToProto()); sent <- err }()
	var remote wire.DefaultNodeInfo
	if _, err := protoio.NewDelimitedReader(sc, p2p.MaxNodeInfoSize()).ReadMsg(&remote); err != nil {
		return nil, err
	}
	if err := <-sent; err != nil {
		return nil, err
	}
	if remote.DefaultNodeID != id || remote.Network != chain || remote.ProtocolVersion.Block != version.BlockProtocol ||
		!bytes.Contains(remote.Channels, []byte{gossip}) || !bytes.Contains(remote.Channels, []byte{state}) {
		return nil, errors.New("incompatible peer")
	}
	return sc, sc.SetDeadline(time.Time{})
}

func receive(node string, b []byte) error {
	e := observation(node, "tx")
	var m mp.Message
	if err := m.Unmarshal(b); err != nil {
		return err
	}
	if m.GetTxs() == nil || len(m.GetTxs().Txs) == 0 {
		return errors.New("empty gossip")
	}
	e.Txs = m.GetTxs().Txs
	select {
	case out <- e:
		return nil
	default:
		return errors.New("observer overflow")
	}
}

func follow(node, id, addr string, key ed25519.PrivKey) error {
	c, err := net.DialTimeout("tcp", addr, 4*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	sc, err := handshake(c, key, id)
	if err != nil {
		return err
	}
	fail := make(chan error, 1)
	stop := func(err error) {
		select {
		case fail <- err:
		default:
		}
	}
	onReceive := func(ch byte, b []byte) {
		if ch == gossip {
			if err := receive(node, b); err != nil {
				stop(err)
			}
		}
	}
	mc := conn.NewMConnection(sc, []*conn.ChannelDescriptor{
		{ID: state, Priority: 5, RecvMessageCapacity: 1 << 20},
		{ID: gossip, Priority: 5, RecvMessageCapacity: 2 << 20},
	}, onReceive, func(v any) { stop(fmt.Errorf("connection: %v", v)) })
	mc.SetLogger(cmtlog.NewNopLogger())
	if err := mc.Start(); err != nil {
		return err
	}
	defer mc.Stop()
	out <- observation(node, "connected")
	var last int64
	for {
		select {
		case err := <-fail:
			return err
		case <-mc.Quit():
			select {
			case err := <-fail:
				return err
			case <-time.After(time.Second):
				return errors.New("disconnected")
			}
		case h := <-updates[node]:
			if h.Height <= last {
				continue
			}
			// Comet gates gossip on the receiver's height. Report the header we
			// actually read and its last commit round, never a guessed future height.
			msg := (&cs.NewRoundStep{Height: h.Height, Step: 1, LastCommitRound: h.Round}).Wrap()
			raw, err := proto.Marshal(msg)
			if err != nil {
				return err
			}
			if !mc.TrySend(state, raw) {
				return errors.New("height queue full")
			}
			last = h.Height
		}
	}
}

var updates = map[string]chan head{}

func watch(node, id string, key ed25519.PrivKey) {
	addr := "thornode." + node + ".svc.cluster.local:27146"
	if node == "native" {
		addr = "thorchain-p2p.thorchain-reader.svc.cluster.local:26656"
	}
	for {
		err := follow(node, id, addr, key)
		e := observation(node, "gap")
		e.Error = err.Error()
		out <- e
		time.Sleep(60 * time.Second)
	}
}
func main() {
	key, err := identity(os.Getenv("OBSERVER_KEY_DIR"))
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("paper observer peer ID %s", p2p.PubKeyToID(key.PubKey()))
	peers := map[string]string{}
	ids := map[string]bool{}
	for _, pin := range strings.Fields(os.Getenv("PEERS")) {
		n, id, ok := strings.Cut(pin, "=")
		if !ok || len(id) != 40 || n == "" || peers[n] != "" || ids[id] {
			log.Fatal("invalid or duplicate peer")
		}
		peers[n] = id
		ids[id] = true
		updates[n] = make(chan head, 1)
	}
	if len(peers) == 0 {
		log.Fatal("missing pins")
	}
	for n, id := range peers {
		go watch(n, id, key)
	}
	go func() {
		enc := json.NewEncoder(os.Stdout)
		for e := range out {
			if err := enc.Encode(e); err != nil {
				log.Fatal(err)
			}
		}
	}()
	dec := json.NewDecoder(os.Stdin)
	for {
		var h head
		if err := dec.Decode(&h); err != nil {
			log.Fatal(err)
		}
		if h.Height <= 1 || h.Round < 0 {
			log.Fatal("bad header")
		}
		for _, ch := range updates {
			select {
			case <-ch:
			default:
			}
			ch <- h
		}
	}
}
