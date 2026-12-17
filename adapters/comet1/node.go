package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/PFC-Validator/pledge-streamer/votes"
	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/p2p"
)

type node struct {
	client   *http.Client
	rpc, lcd int
	chain    string
	seeds    []*p2p.NetAddress
}

func (n node) get(ctx context.Context, port int, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("http://127.0.0.1:%d%s", port, path), nil)
	if err != nil {
		return err
	}
	res, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("node returned %d", res.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(out)
}

func (n node) head(ctx context.Context) (int64, error) {
	var r struct {
		Result struct {
			Info struct{ Network string } `json:"node_info"`
			Sync struct {
				Height   int64     `json:"latest_block_height,string"`
				At       time.Time `json:"latest_block_time"`
				Catching bool      `json:"catching_up"`
			} `json:"sync_info"`
		}
	}
	if err := n.get(ctx, n.rpc, "/status", &r); err != nil {
		return 0, err
	}
	s := r.Result.Sync
	if r.Result.Info.Network != n.chain || s.Catching || s.Height <= 0 || time.Since(s.At) > 15*time.Second || time.Until(s.At) > 5*time.Second {
		return 0, fmt.Errorf("waiting for synced %s node", n.chain)
	}
	return s.Height, nil
}

type validator struct {
	Address string
	PK      struct {
		Type  string
		Value []byte
	} `json:"pub_key"`
}

func (n node) validators(ctx context.Context, h int64) ([]validator, error) {
	var all []validator
	seen := map[string]bool{}
	for page := 1; page <= 6; page++ {
		var r struct {
			Result struct {
				Height     int64 `json:"block_height,string"`
				Total      int   `json:"total,string"`
				Validators []validator
			}
		}
		if err := n.get(ctx, n.rpc, fmt.Sprintf("/validators?height=%d&per_page=100&page=%d", h, page), &r); err != nil {
			return nil, err
		}
		a := r.Result
		if a.Height != h || a.Total > 512 || len(a.Validators) == 0 || len(a.Validators)+len(all) > a.Total {
			return nil, fmt.Errorf("incomplete validator set at %d", h)
		}
		for _, v := range a.Validators {
			if v.PK.Type != "tendermint/PubKeyEd25519" || len(v.PK.Value) != ed25519.PubKeySize || ed25519.PubKey(v.PK.Value).Address().String() != v.Address || seen[v.Address] {
				return nil, fmt.Errorf("unsupported or inconsistent validator at %d", h)
			}
			seen[v.Address] = true
		}
		all = append(all, a.Validators...)
		if len(all) == a.Total {
			return all, nil
		}
	}
	return nil, fmt.Errorf("too many validator pages")
}

// Staking labels are optional. Only the height-pinned Comet keys verify votes.
func (n node) names(ctx context.Context) votes.Names {
	names := votes.Names{}
	if n.lcd == 0 {
		return names
	}
	var r struct {
		Validators []struct {
			Op          string `json:"operator_address"`
			Description struct{ Moniker string }
			Key         struct {
				Key  []byte
				Type string `json:"@type"`
			} `json:"consensus_pubkey"`
		}
	}
	if n.get(ctx, n.lcd, "/cosmos/staking/v1beta1/validators?status=BOND_STATUS_BONDED&pagination.limit=512", &r) == nil {
		for _, v := range r.Validators {
			if len(v.Key.Key) == ed25519.PubKeySize && v.Key.Type == "/cosmos.crypto.ed25519.PubKey" && len(v.Description.Moniker) <= 256 && len(v.Op) <= 96 {
				names[ed25519.PubKey(v.Key.Key).Address().String()] = votes.Name{Operator: v.Op, Moniker: v.Description.Moniker}
			}
		}
	}
	return names
}

type remote struct {
	IP   string `json:"remote_ip"`
	Info struct {
		ID      p2p.ID
		Address string `json:"listen_addr"`
		Network string
	} `json:"node_info"`
}

// Use the socket IP seen by our trusted node, never a peer-supplied host.
// Only the P2P port explicitly configured by the operator can be dialled.
func (r remote) candidate(chain string, port int) *p2p.NetAddress {
	_, p, err := net.SplitHostPort(strings.TrimPrefix(r.Info.Address, "tcp://"))
	ip := net.ParseIP(r.IP).To4()
	a := &p2p.NetAddress{ID: r.Info.ID, IP: ip, Port: uint16(port)}
	if err != nil || p != strconv.Itoa(port) || r.Info.Network != chain || !publicPeer(a, port) {
		return nil
	}
	return a
}

func (n node) candidates(ctx context.Context, port int) []*p2p.NetAddress {
	var r struct{ Result struct{ Peers []remote } }
	if n.get(ctx, n.rpc, "/net_info", &r) != nil {
		return nil
	}
	// Some peers limit simultaneous connections from one IP. Prefer
	// independent candidates over peers already attached to the node.
	if len(n.seeds) > 0 {
		attached := map[p2p.ID]bool{}
		for _, peer := range r.Result.Peers {
			attached[peer.Info.ID] = true
		}
		var independent []*p2p.NetAddress
		for _, a := range n.seeds {
			if !attached[a.ID] {
				independent = append(independent, a)
			}
		}
		if len(independent) > 0 {
			return independent
		}
	}
	var out []*p2p.NetAddress
	for _, peer := range r.Result.Peers {
		if a := peer.candidate(n.chain, port); a != nil {
			out = append(out, a)
		}
	}
	return out
}

func publicPeer(a *p2p.NetAddress, port int) bool {
	if a == nil || int(a.Port) != port {
		return false
	}
	ip := a.IP.To4()
	if ip == nil || ip.IsPrivate() || !ip.IsGlobalUnicast() || ip[0] >= 224 || ip[0] == 0 {
		return false
	}
	if ip[0] == 100 && ip[1]&192 == 64 || ip[0] == 198 && ip[1]&254 == 18 {
		return false
	}
	return a.Routable()
}

// Read only public endpoint records from a snapshot of Comet's address
// book. The handshake still verifies peer ID, chain and protocol version.
func readBook(r io.Reader, port int) ([]*p2p.NetAddress, error) {
	var book struct {
		Addrs []struct{ Addr *p2p.NetAddress }
	}
	if err := json.NewDecoder(io.LimitReader(r, 16<<20)).Decode(&book); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []*p2p.NetAddress
	for _, rec := range book.Addrs {
		a := rec.Addr
		if !publicPeer(a, port) || seen[a.IP.String()] {
			continue
		}
		seen[a.IP.String()] = true
		out = append(out, a)
		if len(out) >= 4096 {
			break
		}
	}
	return out, nil
}
