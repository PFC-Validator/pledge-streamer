package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

// Compatibility adapter for embedded nodes predating the discovery endpoint.
// Only the validated local clock supplies heights. Never use execution RPC.
type localDiscovery struct {
	mesh       bool // Dedicated mTLS peer already supplied a chain-checked snapshot.
	mu         sync.Mutex
	chain, rpc string
	client     *http.Client
	obs        *ibc.Observer
	cursor     int64
	next       time.Time
}

func newLocalDiscovery(chain, rpc string, c *http.Client) (*localDiscovery, error) {
	o, err := ibc.NewUnpaired(chain)
	if err != nil {
		return nil, err
	}
	return &localDiscovery{chain: chain, rpc: rpc, client: c, obs: o}, nil
}

// One worker at most. Slow consumers skip snapshots and resume at the
// cursor, with observer gap counters when outside the bounded catch-up.
func (d *localDiscovery) offer(s ibc.Snapshot) {
	if !d.mu.TryLock() {
		return
	}
	if time.Now().Before(d.next) {
		d.mu.Unlock()
		return
	}
	d.next = time.Now().Add(2 * time.Second)
	go func() {
		defer d.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		d.read(ctx, s)
	}()
}

func (d *localDiscovery) result(ctx context.Context, body string) json.RawMessage {
	req, err := http.NewRequestWithContext(ctx, "POST", d.rpc, strings.NewReader(body))
	if err != nil {
		return nil
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := d.client.Do(req)
	if err != nil {
		return nil
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil
	}
	const limit = 8 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	var in struct {
		Result json.RawMessage
		Error  json.RawMessage
	}
	if err != nil || len(b) > limit || json.Unmarshal(b, &in) != nil || len(in.Error) > 0 || string(in.Result) == "null" {
		return nil
	}
	return in.Result
}

func (d *localDiscovery) read(ctx context.Context, s ibc.Snapshot) {
	if s.Chain != d.chain || len(s.Blocks) == 0 || s.Blocks[len(s.Blocks)-1].Height <= d.cursor {
		return
	}
	var status struct {
		Node struct{ Network string } `json:"node_info"`
	}
	if !d.mesh && (json.Unmarshal(d.result(ctx, `{"jsonrpc":"2.0","id":1,"method":"status","params":{}}`), &status) != nil || status.Node.Network != d.chain) {
		return
	}
	clocks := s.Blocks[max(0, len(s.Blocks)-32):]
	for _, c := range clocks {
		if c.Height <= d.cursor || c.Seen <= 0 || c.Seen > time.Now().UnixMilli()+2000 {
			continue
		}
		raw := d.result(ctx, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"block_results","params":{"height":"%d"}}`, c.Height))
		if raw == nil {
			// A transient error at the tip can be retried on the next poll.
			if ctx.Err() != nil || c.Height == clocks[len(clocks)-1].Height {
				return
			}
			log.Printf("discovery missing %s height %d", d.chain, c.Height)
		}
		d.obs.Observe(d.chain, c.Height, "local", time.UnixMilli(c.Seen), raw)
		d.cursor = c.Height
	}
}
