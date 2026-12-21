package main

import (
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"math"
	"math/rand"
	"strconv"
	"time"
)

func demoConfig() portalConfig {
	c := portalConfig{Environment: "mainnet"}
	for _, x := range [][3]string{{"osmosis-1", "Osmosis", "OSMO"}, {"phoenix-1", "Phoenix", "LUNA"}, {"secret-4", "Secret", "SCRT"}, {"injective-1", "Injective", "INJ"}} {
		c.Chains = append(c.Chains, WalletChain{ID: x[0], Name: x[1], Symbol: x[2]})
		c.Feeds = append(c.Feeds, Feed{Chain: x[0], Name: x[1], Mode: "observer", Slug: x[0]})
	}
	for _, p := range [][4]int{{0, 251, 1, 1}, {0, 88, 2, 1}, {0, 122, 3, 8}, {1, 3, 2, 16}, {1, 255, 3, 151}, {2, 23, 3, 88}} {
		c.Routes = append(c.Routes, ibc.Route{A: ibc.End{Chain: c.Chains[p[0]].ID, Channel: "channel-" + strconv.Itoa(p[1])}, B: ibc.End{Chain: c.Chains[p[2]].ID, Channel: "channel-" + strconv.Itoa(p[3])}})
	}
	for _, i := range []int{2, 3} {
		c.RelayChannels = append(c.RelayChannels, relayChannel{Route: c.Routes[i]})
	}
	return c
}

// Demo observations are synthetic and never share the persistent history.
func seedDemo(a *Analytics, c portalConfig) {
	operators := []struct{ signer, memo string }{
		{"Northstar", "Northstar | Hermes v1.10.0"},
		{"Aurora", "Aurora | Streamer"},
		{"Beacon", "Beacon | rly(v2.6.0)"},
		{"Orion", "Orion | ts-relayer"},
		{"Polaris", "Polaris | Union Voyager"},
		{"Farpoint", ""},
		{"Helix", "Hermes v1.10.0"},
		{"Zenith", "Hermes v1.10.0"},
	}
	memos := map[string]string{}
	for _, op := range operators {
		memos[op.signer] = op.memo
	}
	rng := rand.New(rand.NewSource(1219))
	now := time.Now().UnixMilli()
	for i := 21000; i >= 0; i-- {
		r := c.Routes[rng.Intn(len(c.Routes))]
		if rng.Intn(3) == 0 {
			r = c.Routes[2]
		}
		if rng.Intn(2) == 1 {
			r.A, r.B = r.B, r.A
		}
		t := now - int64(i)*28800 - 15000
		f := float64(i) / 125
		base := map[string]int64{"osmosis-1": 2100, "phoenix-1": 5100, "secret-4": 6400, "injective-1": 1500}
		recv := t + base[r.B.Chain] + int64(2400+1200*math.Sin(f*1.3)+900*math.Cos(f*2.1)+rng.Float64()*3700)
		ack := recv + base[r.A.Chain] + int64(1550+1000*math.Cos(f*1.6)+600*math.Sin(f*2.7)+rng.Float64()*3100)
		event := func(k, chain string, ms int64) {
			if ms > now {
				return
			}
			signer := ""
			if k == ibc.Receive || k == ibc.Acknowledge {
				signer = operators[int(math.Pow(rng.Float64(), 1.65)*float64(len(operators)))].signer
			}
			a.demoAdd(chain, ibc.Event{Kind: k, Src: r.A, Dst: r.B, Sequence: strconv.Itoa(783210 - i), Seen: ms, Height: ms / 1000}, signer)
		}
		event(ibc.Send, r.A.Chain, t)
		if i%337 == 0 {
			event(ibc.Timeout, r.A.Chain, t+120000)
			continue
		}
		if i%113 == 1 {
			continue
		}
		event(ibc.Receive, r.B.Chain, recv)
		event(ibc.WriteAck, r.B.Chain, recv)
		if i%97 != 3 {
			event(ibc.Acknowledge, r.A.Chain, ack)
		}
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	seedDiscovery(a, now)
	for k, v := range a.history {
		v.Packet.RecvMemo = memos[v.Packet.RecvSigner]
		v.Packet.AckMemo = memos[v.Packet.AckSigner]
		a.history[k] = v
	}
}

// Synthetic discovery stays separate from the configured transfer routes.
func seedDiscovery(a *Analytics, now int64) {
	for i, peer := range []string{"cosmoshub-4", "noble-1", "stride-1", "axelar-dojo-1", "unknown", "kaiyo-1"} {
		local := []string{"osmosis-1", "phoenix-1", "injective-1", "secret-4", "osmosis-1", "osmosis-1"}[i]
		a.discovery.names[peer] = []string{"Cosmos Hub", "Noble", "Stride", "Axelar", "Unidentified", "Kujira"}[i]
		for _, out := range []bool{true, false} {
			p := discoveredPath{packetPath: packetPath{local, peer, "channel-" + strconv.Itoa(900+i), "channel-" + strconv.Itoa(800+i)}, SourcePort: "transfer", DestinationPort: "transfer"}
			if !out {
				p.Source, p.Destination = p.Destination, p.Source
				p.SourceChannel, p.DestinationChannel = p.DestinationChannel, p.SourceChannel
			}
			rows := map[uint64]packetTimes{}
			for j := 1; j <= 180/(i+1); j++ {
				t := now - int64(j*120000+i*1000)
				if out {
					rows[uint64(j)] = packetTimes{Send: t, Ack: t + 7500 + int64(j*30)}
				} else {
					rows[uint64(j)] = packetTimes{Recv: t, Written: t}
				}
			}
			a.discovery.packets[p] = rows
			a.discovery.count += len(rows)
		}
	}
	for chain, h := range a.health {
		h.discoveryHealth = discoveryHealth{Status: "fresh", Seen: now, Height: h.Height}
		a.health[chain] = h
	}
}
