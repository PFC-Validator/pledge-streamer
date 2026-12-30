// Streamer testnet relay. Each signer has a separate key volume and
// only exposes its public identity and a bounded signing socket.
package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	relay "github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	rpc "github.com/cometbft/cometbft/rpc/client/http"
	"github.com/cosmos/cosmos-sdk/crypto/keys/secp256k1"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"golang.org/x/sync/errgroup"
)

const p = ibc.Pledge2Chain
const h = "provider"
const o = "osmo-test-5"

type profile struct {
	prefix, denom, price string
	max                  uint64
}

var networks = map[string]profile{p: {"terra", "uluna", "0.020", 40000}, h: {"cosmos", "uatom", "0.01", 25000}, o: {"osmo", "uosmo", "0.032", 70000}}

type end struct{ chain, channel, client, connection string }
type path struct{ a, b end }

var observationPaths = []path{
	{end{p, "channel-632", "07-tendermint-439", "connection-452"}, end{h, "channel-614", "07-tendermint-481", "connection-331"}},
	{end{p, "channel-633", "07-tendermint-440", "connection-453"}, end{o, "channel-11873", "07-tendermint-5303", "connection-4634"}},
	{end{h, "channel-603", "07-tendermint-469", "connection-318"}, end{o, "channel-11867", "07-tendermint-5299", "connection-4629"}},
}

var paths = observationPaths

// Select the active fleet once at startup, before any signer or observer runs.
// Keep the original channel pairs for embedded journal validation and replay.
func providerOsmoOnly() {
	delete(networks, p)
	paths = nil
	for _, r := range observationPaths {
		if r.a.chain == h && r.b.chain == o {
			paths = append(paths, r)
		}
	}
}

func (e end) id() ibc.End { return ibc.End{Chain: e.chain, Channel: e.channel} }

func lanes(id string) []path { return lanesFor(id, paths) }

func lanesFor(id string, routes []path) []path {
	var v []path
	for _, r := range routes {
		if r.a.chain == id {
			v = append(v, r)
		} else if r.b.chain == id {
			v = append(v, path{r.b, r.a})
		}
	}
	return v
}

func allowed(raw []byte, id, addr string) bool {
	var doc txtypes.SignDoc
	var body txtypes.TxBody
	var info txtypes.AuthInfo
	n, ok := networks[id]
	if !ok || doc.Unmarshal(raw) != nil || doc.ChainId != id || body.Unmarshal(doc.BodyBytes) != nil || info.Unmarshal(doc.AuthInfoBytes) != nil || len(info.SignerInfos) != 1 || info.Fee == nil || info.Tip != nil {
		return false
	}
	f := info.Fee
	if f.GasLimit == 0 || f.GasLimit > 2000000 || len(f.Amount) != 1 || f.Amount[0].Denom != n.denom || f.Amount[0].Amount.IsNil() || !f.Amount[0].Amount.IsUint64() || f.Amount[0].Amount.Uint64() > n.max || f.Payer != "" || f.Granter != "" || body.Memo != "" || body.TimeoutHeight == 0 || len(body.ExtensionOptions)+len(body.NonCriticalExtensionOptions) != 0 || len(body.Messages) == 0 || len(body.Messages) > 6 {
		return false
	}
	for i, m := range body.Messages {
		if m == nil {
			return false
		}
		var pkt ch.Packet
		var client, signer string
		switch m.TypeUrl {
		case "/ibc.core.client.v1.MsgUpdateClient":
			var v cl.MsgUpdateClient
			if v.Unmarshal(m.Value) != nil || v.ClientMessage == nil || v.ClientMessage.TypeUrl != "/ibc.lightclients.tendermint.v1.Header" || v.ClientId == "" {
				return false
			}
			client = v.ClientId
			signer = v.Signer
		case "/ibc.core.channel.v1.MsgRecvPacket":
			var v ch.MsgRecvPacket
			if v.Unmarshal(m.Value) != nil {
				return false
			}
			pkt = v.Packet
			signer = v.Signer
			pkt.SourceChannel, pkt.DestinationChannel = pkt.DestinationChannel, pkt.SourceChannel
		case "/ibc.core.channel.v1.MsgAcknowledgement":
			var v ch.MsgAcknowledgement
			if v.Unmarshal(m.Value) != nil {
				return false
			}
			pkt = v.Packet
			signer = v.Signer
		case "/ibc.core.channel.v1.MsgTimeout":
			var v ch.MsgTimeout
			if v.Unmarshal(m.Value) != nil {
				return false
			}
			pkt = v.Packet
			signer = v.Signer
		default:
			return false
		}
		match := false
		for _, r := range lanes(id) {
			if client == r.a.client || client == "" && i == len(body.Messages)-1 && pkt.SourcePort == "transfer" && pkt.DestinationPort == "transfer" && pkt.SourceChannel == r.a.channel && pkt.DestinationChannel == r.b.channel {
				match = true
			}
		}
		if !match || signer != addr {
			return false
		}
	}
	return true
}

type identity struct{ Address, PublicKey string }

func socket(id string) string { return "/run/relay/" + id + ".sock" }

func serveSigner(id string) error {
	n, ok := networks[id]
	if !ok {
		return errors.New("unknown network")
	}
	const file = "/key/fee.key"
	b, e := os.ReadFile(file)
	if os.IsNotExist(e) {
		key := secp256k1.GenPrivKey()
		f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		if _, err = f.Write(key.Key); err == nil {
			err = f.Sync()
		}
		f.Close()
		if err != nil {
			return err
		}
		b = key.Key
		e = nil
	}
	if e != nil || len(b) != 32 {
		return errors.New("invalid test fee key")
	}
	key := &secp256k1.PrivKey{Key: b}
	addr, e := bech32.ConvertAndEncode(n.prefix, key.PubKey().Address())
	if e != nil {
		return e
	}
	identityJSON, _ := json.Marshal(identity{addr, hex.EncodeToString(key.PubKey().Bytes())})
	log.Printf("test fee address %s %s", id, addr)
	os.Remove(socket(id))
	l, e := net.Listen("unix", socket(id))
	if e != nil {
		return e
	}
	defer l.Close()
	for {
		c, e := l.Accept()
		if e != nil {
			return e
		}
		c.SetDeadline(time.Now().Add(3 * time.Second))
		data, err := io.ReadAll(io.LimitReader(c, 2<<20))
		if err == nil {
			if bytes.Equal(data, []byte("identity")) {
				c.Write(identityJSON)
			} else if allowed(data, id, addr) {
				if sig, err := key.Sign(data); err == nil {
					c.Write(sig)
				}
			}
		}
		c.Close()
	}
}

func ask(id string, b []byte) ([]byte, error) {
	if _, ok := networks[id]; !ok {
		return nil, errors.New("wrong chain")
	}
	c, err := net.DialTimeout("unix", socket(id), time.Second)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err = c.Write(b); err != nil {
		return nil, err
	}
	if err = c.(*net.UnixConn).CloseWrite(); err != nil {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(c, 1024))
}

func main() {
	if filepath.Base(os.Args[0]) == "relay-sign" {
		b, e := io.ReadAll(io.LimitReader(os.Stdin, 2<<20))
		var doc txtypes.SignDoc
		if e != nil || doc.Unmarshal(b) != nil {
			os.Exit(1)
		}
		sig, e := ask(doc.ChainId, b)
		if e != nil || len(sig) != 64 {
			os.Exit(1)
		}
		os.Stdout.Write(sig)
		return
	}
	id := flag.String("signer", "", "serve the specified testnet fee account")
	cfg := flag.String("config", "", "testnet observer profiles")
	live := flag.Bool("broadcast", false, "enable testnet signing via dedicated sockets")
	prime := flag.Bool("prime-clients", false, "allow one early refresh per light-path client below a mounted reader checkpoint")
	pair := flag.Bool("provider-osmo-only", false, "run only the provider and osmo-test-5 pair (also set on signers and readiness)")
	ready := flag.Bool("ready", false, "check local reader readiness")
	verify := flag.Bool("check-embedded", false, "verify an embedded reader without a signer")
	chain := flag.String("chain", p, "embedded chain ID for -check-embedded")
	flag.Parse()
	if *pair {
		providerOsmoOnly()
	}
	if *verify {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
		defer cancel()
		profile, err := native.ForChain(*chain)
		if err != nil {
			log.Fatal(err)
		}
		if err := relay.CheckEmbeddedFor(ctx, profile.Chain, profile.ClientDir); err != nil {
			log.Fatal(err)
		}
		return
	}
	if *ready {
		hc := http.Client{Timeout: time.Second}
		for id := range networks {
			profile, err := native.ForChain(id)
			if err != nil {
				log.Fatal(err)
			}
			res, err := hc.Get("http://127.0.0.1:" + profile.FeedPort + "/readyz")
			if err != nil || res.StatusCode != 204 {
				os.Exit(1)
			}
			res.Body.Close()
		}
		return
	}
	if *id != "" {
		log.Fatal(serveSigner(*id))
	}
	raw, err := os.ReadFile(*cfg)
	if err != nil {
		log.Fatal(err)
	}
	var configs []relay.Config
	if json.Unmarshal(raw, &configs) != nil || !validConfigs(configs) {
		log.Fatal("expected one profile per active testnet")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	g, run := errgroup.WithContext(ctx)
	d := &fleet{nodes: map[string]*node{}, wake: make(chan ibc.Event, 128), live: *live}
	for _, c := range configs {
		n := networks[c.Chain]
		routes := paths
		if c.Profile != "" {
			routes = observationPaths
		}
		for _, r := range lanesFor(c.Chain, routes) {
			c.Routes = append(c.Routes, ibc.Route{A: r.a.id(), B: r.b.id()})
		}
		var w identity
		if *live {
			for i := 0; i < 30; i++ {
				data, err := ask(c.Chain, []byte("identity"))
				if err == nil && json.Unmarshal(data, &w) == nil {
					break
				}
				time.Sleep(time.Second)
			}
			if w.Address == "" {
				log.Fatal("signer unavailable")
			}
		} else {
			w.Address, _ = bech32.ConvertAndEncode(n.prefix, make([]byte, 20))
		}
		t := tx.Config{ChainID: c.Chain, Address: w.Address, PublicKey: w.PublicKey, GasPrice: n.price + n.denom, MaxFee: fmt.Sprint(n.max) + n.denom, MaxGas: 2000000, Signer: "/bin/relay-sign", Broadcast: *live}
		if c.Profile != "" {
			profile, err := native.ForChain(c.Chain)
			if err != nil {
				log.Fatal(err)
			}
			host, err := relay.NewEmbeddedFor(c.Chain, c.Routes, profile.ClientDir)
			if err != nil {
				log.Fatal(err)
			}
			nd := &node{backend: host, embedded: host, config: t, dir: "/data"}
			d.nodes[c.Chain] = nd
			g.Go(func() error {
				return host.Run(run, nd.file("native-events"), func(s ibc.Snapshot) { nd.notify(s, d.wake) })
			})
			continue
		}
		hc := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		if c.Chain == o {
			hc.Transport = &budget{transport: http.DefaultTransport}
		}
		client, e := rpc.NewWithClient(c.IBCOnly.Providers[0], "/websocket", hc)
		if e != nil {
			log.Fatal(e)
		}
		nd := &node{backend: client, remote: client, config: t, dir: filepath.Dir(c.IBCOnly.File)}
		if *prime {
			pin, err := native.Pinned(c.Chain)
			if err != nil {
				log.Fatal(err)
			}
			if err = nd.prepareCutover(pin); err != nil {
				log.Fatal(err)
			}
		}
		d.nodes[c.Chain] = nd
		g.Go(func() error {
			return relay.RunTestObserver(run, c, func(s ibc.Snapshot) { nd.notify(s, d.wake) }, hc.Transport)
		})
	}
	g.Go(func() error { return d.run(run) })
	if e := g.Wait(); e != nil {
		log.Fatal(e)
	}
}

func validConfigs(configs []relay.Config) bool {
	if len(configs) != len(networks) {
		return false
	}
	seen := map[string]bool{}
	for _, c := range configs {
		if _, ok := networks[c.Chain]; !ok || seen[c.Chain] || !validProfile(c) {
			return false
		}
		seen[c.Chain] = true
	}
	return true
}

func validProfile(c relay.Config) bool {
	profile, err := native.ForChain(c.Chain)
	if err != nil {
		return false
	}
	if c.Chain == p || c.Profile != "" {
		return c.Profile == profile.Slug+"-embedded" && c.Tx == nil && c.Mesh == (relay.Mesh{}) && c.Journal == "" && c.MaxAttempts == 0 && c.Feed == "" && c.IBCOnly == nil && c.RPC == "" && len(c.Peers) == 0 && len(c.Routes) == 0 && !c.Standby
	}
	return c.Profile == "" && c.IBCOnly != nil && len(c.IBCOnly.Providers) > 0
}
