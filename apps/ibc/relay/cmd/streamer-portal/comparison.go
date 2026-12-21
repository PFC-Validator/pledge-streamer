package main

import (
	"errors"
	"regexp"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

// The comparison profile is descriptive only. It must never enable a wallet
// route, recovery operation or signer. RelayOn identifies a single active end.
type relayChannel struct {
	ibc.Route
	RelayOn string `json:"relay_on,omitempty"`
	StartA  int64  `json:"start_a_ms,omitempty"`
	StartB  int64  `json:"start_b_ms,omitempty"`
}

func (a *Analytics) setRelayChannels(channels []relayChannel) error {
	seen := map[ibc.End]bool{}
	for _, c := range channels {
		if c.A.PortID() != "transfer" || c.B.PortID() != "transfer" {
			return errors.New("relay comparison requires transfer ports")
		}
		c.A.Port, c.B.Port = "", ""
		if c.StartA < 0 || c.StartB < 0 || !a.valid(keyOf(c.A, c.B, "1")) || seen[c.A] || seen[c.B] ||
			(c.RelayOn != "" && c.RelayOn != c.A.Chain && c.RelayOn != c.B.Chain) {
			return errors.New("invalid or repeated relay comparison endpoint")
		}
		seen[c.A], seen[c.B] = true, true
	}
	a.relayChannels = channels
	return nil
}

// Dated operator checks for missing peers. These describe coverage only.
// They do not create paths, alter counters, or enable wallet operations.
type relayGap struct {
	Chain   string `json:"chain"`
	Peer    string `json:"peer"`
	Checked string `json:"checked_on"`
	Reason  string `json:"reason"`
	Channel string `json:"channel,omitempty"`
	Remote  string `json:"remote_channel,omitempty"`
	Client  string `json:"client,omitempty"`
}

var gapClient = regexp.MustCompile(`^07-tendermint-[0-9]+$`)

func (a *Analytics) setRelayGaps(gaps []relayGap) error {
	for _, g := range gaps {
		if _, err := time.Parse(time.DateOnly, g.Checked); err != nil || !a.known[g.Chain] || !a.known[g.Peer] || g.Chain == g.Peer {
			return errors.New("invalid relay gap endpoints or date")
		}
		switch g.Reason {
		case "expired_client":
			if !channelNumber.MatchString(g.Channel) || !channelNumber.MatchString(g.Remote) || !gapClient.MatchString(g.Client) {
				return errors.New("invalid expired client")
			}
		case "no_channel":
			if g.Channel != "" || g.Remote != "" || g.Client != "" {
				return errors.New("unexpected channel or client")
			}
		default:
			return errors.New("unknown relay gap reason")
		}
		for _, c := range a.relayChannels {
			if c.A.Chain == g.Chain && c.B.Chain == g.Peer || c.A.Chain == g.Peer && c.B.Chain == g.Chain {
				return errors.New("relay gap conflicts with configured peer")
			}
		}
	}
	a.relayGaps = gaps
	return nil
}

type softwareTotals map[string]*credits

func (s softwareTotals) add(name string, ack bool, value *int64) {
	if s[name] == nil {
		s[name] = new(credits)
	}
	s[name].add(ack, value)
}

func (s softwareTotals) finish() {
	for _, r := range s {
		r.finish()
	}
}

type channelComparison struct {
	relayChannel
	Measured bool           `json:"measured"`
	Both     softwareTotals `json:"both"`
	Forward  softwareTotals `json:"forward"`
	Reverse  softwareTotals `json:"reverse"`
}

type relayComparison struct {
	Gaps     []relayGap                `json:"gaps,omitempty"`
	ByChain  map[string]softwareTotals `json:"by_chain"`
	All      softwareTotals            `json:"all"`
	Channels []*channelComparison      `json:"channels"`
	paths    map[packetPath]comparisonDirection
}

type comparisonDirection struct {
	channel *channelComparison
	rows    softwareTotals
}

// Pool individual samples before the packet list is clipped. Neither the
// global discovery totals nor averages of per-route percentiles are suitable.
func (a *Analytics) comparison() *relayComparison {
	if len(a.relayChannels) == 0 && len(a.relayGaps) == 0 {
		return nil
	}
	b := &relayComparison{Gaps: a.relayGaps, Channels: []*channelComparison{}, ByChain: map[string]softwareTotals{}, All: softwareTotals{}, paths: map[packetPath]comparisonDirection{}}
	for _, c := range a.relayChannels {
		f, r := keyOf(c.A, c.B, "").packetPath, keyOf(c.B, c.A, "").packetPath
		// Discovery alone is not a relay declaration. Require a configured
		// pair, exact transfer port mappings and data from both readers.
		matches := func(here, there ibc.End) bool {
			return a.discovery.peers[endpointPair{here.Chain, here.Channel, "transfer", there.Channel, "transfer"}] == there.Chain && a.health[here.Chain].discoveryHealth.Height > 0
		}
		measured := a.routes[f] && a.routes[r] || matches(c.A, c.B) && matches(c.B, c.A)
		p := &channelComparison{relayChannel: c, Measured: measured, Both: softwareTotals{}, Forward: softwareTotals{}, Reverse: softwareTotals{}}
		b.Channels = append(b.Channels, p)
		if p.Measured {
			for _, id := range []string{c.A.Chain, c.B.Chain} {
				if (c.RelayOn == "" || c.RelayOn == id) && b.ByChain[id] == nil {
					b.ByChain[id] = softwareTotals{}
				}
			}
			b.paths[f] = comparisonDirection{p, p.Forward}
			b.paths[r] = comparisonDirection{p, p.Reverse}
		}
	}
	return b
}

func (b *relayComparison) add(path packetPath, chain, name string, ack bool, value *int64, at int64) {
	if b == nil {
		return
	}
	d, ok := b.paths[path]
	if !ok || (d.channel.RelayOn != "" && d.channel.RelayOn != chain) {
		return
	}
	start := d.channel.StartA
	if chain == d.channel.B.Chain {
		start = d.channel.StartB
	}
	if at < start {
		return
	}
	b.ByChain[chain].add(name, ack, value)
	b.All.add(name, ack, value)
	d.channel.Both.add(name, ack, value)
	d.rows.add(name, ack, value)
}

func (b *relayComparison) finish() {
	if b == nil {
		return
	}
	b.All.finish()
	for _, scope := range b.ByChain {
		scope.finish()
	}
	for _, c := range b.Channels {
		c.Both.finish()
		c.Forward.finish()
		c.Reverse.finish()
	}
}
