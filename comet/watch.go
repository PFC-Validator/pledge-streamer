package comet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gorilla/websocket"
)

const newBlockQuery = "tm.event='NewBlock'"
const websocketReadTimeout = 90 * time.Second

// Watch delivers height hints from one live subscription. The caller should
// reconnect on failure and poll Tip periodically to fill missed heights.
func (c *Client) Watch(ctx context.Context, emit func(int64)) error {
	if emit == nil {
		return errors.New("WebSocket height callback is required")
	}
	return c.watch(ctx, websocketReadTimeout, func(value json.RawMessage, _ time.Time) (bool, error) {
		var event struct {
			Block struct {
				Header struct {
					ChainID string `json:"chain_id"`
					Height  integer
				}
			}
		}
		if err := json.Unmarshal(value, &event); err != nil {
			return false, err
		}
		header := event.Block.Header
		if header.ChainID != c.chainID || header.Height <= 0 {
			return false, fmt.Errorf("%w: NewBlock event has chain ID %q and height %d", errWrongLane, header.ChainID, header.Height)
		}
		emit(int64(header.Height))
		return true, nil
	})
}

type eventConsumer func(json.RawMessage, time.Time) (bool, error)

func (c *Client) watch(ctx context.Context, timeout time.Duration, consume eventConsumer) error {
	attempted := make(map[*node]bool, len(c.nodes))
	var failures []error
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := c.selectNode(0, attempted)
		if n == nil {
			return errors.Join(failures...)
		}
		attempted[n] = true
		if err := c.verify(ctx, n); err != nil {
			c.releaseNode(n)
			failures = append(failures, fmt.Errorf("RPC %s: %w", n.label, err))
			continue
		}
		conn, err := c.connectWebsocket(ctx, n)
		c.releaseNode(n)
		if err != nil {
			failures = append(failures, fmt.Errorf("RPC %s: %w", n.label, err))
			continue
		}
		return c.readWebsocket(ctx, conn, timeout, consume)
	}
}

func (c *Client) connectWebsocket(ctx context.Context, n *node) (*websocket.Conn, error) {
	if err := n.admit(ctx); err != nil {
		return nil, err
	}
	defer func() { <-n.slots }()
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = c.httpClient.Timeout
	conn, response, err := dialer.DialContext(ctx, n.websocketURL, nil)
	if err != nil {
		if response != nil {
			response.Body.Close()
			return nil, fmt.Errorf("WebSocket handshake: HTTP status %d", response.StatusCode)
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("WebSocket handshake failed")
	}
	return conn, nil
}

func (c *Client) readWebsocket(ctx context.Context, conn *websocket.Conn, timeout time.Duration, consume eventConsumer) error {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	conn.SetReadLimit(maxRPCBody)
	_ = conn.SetWriteDeadline(time.Now().Add(c.httpClient.Timeout))
	if err := conn.WriteJSON(map[string]any{
		"jsonrpc": "2.0", "method": "subscribe", "id": "pledge-streamer",
		"params": map[string]string{"query": newBlockQuery},
	}); err != nil {
		return fmt.Errorf("subscribe to NewBlock: %w", err)
	}
	deadline := time.Now().Add(timeout)
	for {
		if time.Now().After(deadline) {
			return errors.New("no stream progress")
		}
		_ = conn.SetReadDeadline(deadline)
		var event envelope
		if err := conn.ReadJSON(&event); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("read NewBlock subscription: %w", err)
		}
		if event.Error != nil {
			event.Error.loadData()
			return fmt.Errorf("subscribe to NewBlock: %w", event.Error)
		}
		at := time.Now().UTC()
		var payload struct {
			Query string
			Data  struct{ Value json.RawMessage }
		}
		if err := json.Unmarshal(event.Result, &payload); err != nil {
			return fmt.Errorf("decode NewBlock event: %w", err)
		}
		if payload.Query == "" {
			continue
		}
		if payload.Query != newBlockQuery {
			return errors.New("unexpected block subscription")
		}
		progress, err := consume(payload.Data.Value, at)
		if err != nil {
			return err
		}
		if progress {
			deadline = time.Now().Add(timeout)
		}
	}
}
