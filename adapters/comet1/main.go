// The vote observer runs beside a trusted local Comet 1 node. Its own
// authenticated outbound connections are independent of the node's switch.
package main

import (
	"context"
	"flag"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/votes"
	"github.com/cometbft/cometbft/config"
	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/p2p"
)

func main() {
	var n node
	var slug, book string
	flag.StringVar(&book, "addrbook", "", "optional read-only Comet address book snapshot")
	var port, limit int
	flag.StringVar(&n.chain, "chain", "", "expected chain ID")
	flag.StringVar(&slug, "slug", "", "network slug")
	flag.IntVar(&n.rpc, "rpc-port", 26657, "trusted loopback Comet RPC")
	flag.IntVar(&n.lcd, "lcd-port", 0, "optional loopback staking REST for validator names")
	flag.IntVar(&port, "peer-port", 26656, "permitted public P2P destination port")
	flag.IntVar(&limit, "peers", 12, "maximum outbound peers (1-40)")
	flag.Parse()
	if n.chain == "" || slug == "" || port < 1 || port > 65535 || limit < 1 || limit > 40 || n.rpc < 1 || n.rpc > 65535 || n.lcd < 0 || n.lcd > 65535 {
		log.Fatal("invalid network, port or peer count")
	}
	if book != "" {
		f, err := os.Open(book)
		if err != nil {
			log.Fatal("unable to open peer address book")
		}
		n.seeds, err = readBook(f, port)
		f.Close()
		if err != nil {
			log.Print("invalid peer snapshot, using local net_info")
		}
		log.Printf("public P2P candidates from address book=%d", len(n.seeds))
	}
	n.client = &http.Client{Timeout: 1500 * time.Millisecond, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	o := &observer{node: n, slug: slug, queue: make(chan sample, 2048)}
	if err := o.run(ctx, port, limit); err != nil {
		log.Fatal(err)
	}
}

func (o *observer) run(ctx context.Context, port, limit int) error {
	key := &p2p.NodeKey{PrivKey: ed25519.GenPrivKey()}
	info := p2p.DefaultNodeInfo{DefaultNodeID: key.ID(), Network: o.node.chain, ProtocolVersion: p2p.ProtocolVersion{P2P: 9, Block: 11}, Version: "1.0.1", ListenAddr: "127.0.0.1:26656", Moniker: "Streamer vote observer", Channels: []byte{0x20, 0x22, 0x23}, Other: p2p.DefaultNodeInfoOther{TxIndex: "off"}}
	cfg := config.DefaultP2PConfig()
	cfg.MaxNumInboundPeers = 0
	cfg.MaxNumOutboundPeers = limit
	cfg.PexReactor = false
	tr := p2p.NewMultiplexTransport(info, *key, p2p.MConnConfig(cfg))
	sw := p2p.NewSwitch(cfg, tr)
	sw.SetNodeInfo(info)
	sw.SetNodeKey(key)
	o.BaseReactor = p2p.NewBaseReactor("VoteObserver", o)
	sw.AddReactor("votes", o)
	if err := tr.Listen(p2p.NetAddress{ID: key.ID(), IP: net.IPv4(127, 0, 0, 1)}); err != nil {
		return err
	}
	defer tr.Close()
	if err := sw.Start(); err != nil {
		return err
	}
	defer sw.Stop()
	closeHTTP, err := votes.Listen(o.serve)
	if err != nil {
		return err
	}
	defer closeHTTP()
	var workers sync.WaitGroup
	workers.Go(func() { o.track(ctx) })
	workers.Go(func() { o.connect(ctx, port, limit) })
	workers.Wait()
	return nil
}

func (o *observer) connect(ctx context.Context, port, limit int) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	retry := map[p2p.ID]time.Time{}
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			o.report()
			t := o.tip.Load()
			if t == nil || now.Sub(t.at) > 4*time.Second || o.Switch.Peers().Size() >= limit {
				continue
			}
			for id, until := range retry {
				if now.After(until) {
					delete(retry, id)
				}
			}
			addrs := o.node.candidates(ctx, port)
			rand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
			var batch sync.WaitGroup
			capacity := min(4, limit-o.Switch.Peers().Size())
			for _, a := range addrs {
				if capacity <= 0 {
					break
				}
				if now.Before(retry[a.ID]) || o.Switch.IsDialingOrExistingAddress(a) {
					continue
				}
				capacity--
				retry[a.ID] = now.Add(5 * time.Minute)
				batch.Go(func() {
					o.dials.Add(1)
					if err := o.Switch.DialPeerWithAddress(a); err != nil {
						if o.dials.Load() <= 12 {
							log.Printf("P2P dial failed (%T)", err)
						}
					} else {
						o.sessions.Add(1)
					}
				})
			}
			batch.Wait()
		}
	}
}
