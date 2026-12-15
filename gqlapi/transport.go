package gqlapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	graphql "github.com/graph-gophers/graphql-go"
)

const (
	wsProtocol       = "graphql-transport-ws"
	requestLimit     = 64 << 10
	wsOperationLimit = 8
)

type operationRequest struct {
	Query         string         `json:"query"`
	OperationName string         `json:"operationName"`
	Variables     map[string]any `json:"variables"`
}

func sameOrigin(r *http.Request) bool {
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return true
	}
	scheme := "http://"
	if r.TLS != nil {
		scheme = "https://"
	}
	return len(origins) == 1 && strings.EqualFold(origins[0], scheme+r.Host)
}

// Transport serves only the reader's loopback GraphQL endpoint. The reader
// lifetime also governs upgraded connections, which http.Server.Close ignores.
func Transport(lifetime context.Context, schema *graphql.Schema) http.Handler {
	posts, sockets := make(chan struct{}, 16), make(chan struct{}, 32)
	upgrade := websocket.Upgrader{Subprotocols: []string{wsProtocol}, HandshakeTimeout: 5 * time.Second, CheckOrigin: sameOrigin}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if lifetime.Err() != nil {
			http.Error(w, "reader stopped", 503)
			return
		}
		if !sameOrigin(r) {
			http.Error(w, "cross-origin request denied", 403)
			return
		}
		switch r.Method {
		case http.MethodPost:
			select {
			case posts <- struct{}{}:
				defer func() { <-posts }()
			default:
				http.Error(w, "query capacity reached", 429)
				return
			}
			media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || media != "application/json" {
				http.Error(w, "expected application/json", 415)
				return
			}
			rc := http.NewResponseController(w)
			_ = rc.SetReadDeadline(time.Now().Add(5 * time.Second))
			_ = rc.SetWriteDeadline(time.Now().Add(20 * time.Second))
			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, requestLimit))
			var maxBytes *http.MaxBytesError
			if errors.As(err, &maxBytes) {
				http.Error(w, "query too large", 413)
				return
			}
			var req operationRequest
			if err != nil || json.Unmarshal(body, &req) != nil || strings.TrimSpace(req.Query) == "" {
				http.Error(w, "expected a GraphQL request", 400)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			defer cancel()
			stop := context.AfterFunc(lifetime, cancel)
			defer stop()
			query, release := withBudget(ctx)
			defer release()
			resp := checkedResponse(query, schema.Exec(query, req.Query, req.OperationName, req.Variables))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
		case http.MethodGet:
			if !websocket.IsWebSocketUpgrade(r) {
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
				_, _ = io.WriteString(w, "Pledge Streamer GraphQL\n\nPOST application/json queries to /graphql.\nUse graphql-transport-ws subscriptions at the same path.\nOpen / for the API directory and examples.\n")
				return
			}
			if !slices.Contains(websocket.Subprotocols(r), wsProtocol) {
				http.Error(w, "expected graphql-transport-ws", 400)
				return
			}
			select {
			case sockets <- struct{}{}:
				defer func() { <-sockets }()
			default:
				http.Error(w, "connection capacity reached", 429)
				return
			}
			socket, err := upgrade.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer socket.Close()
			serveSocket(lifetime, schema, socket)
		default:
			w.Header().Set("Allow", "GET, POST")
			http.Error(w, "method not allowed", 405)
		}
	})
}

type clientFrame struct {
	Type    string          `json:"type"`
	ID      string          `json:"id"`
	Payload json.RawMessage `json:"payload"`
}
type serverFrame struct {
	Type    string `json:"type"`
	ID      string `json:"id,omitempty"`
	Payload any    `json:"payload,omitempty"`
}
type socketOperation struct {
	id     string
	cancel context.CancelFunc
}
type operationEvent struct {
	op    *socketOperation
	frame serverFrame
}

func (op *socketOperation) execute(ctx context.Context, schema *graphql.Schema, req operationRequest, out chan<- operationEvent) {
	send := func(kind string, payload any) bool {
		select {
		case <-ctx.Done():
			return false
		case out <- operationEvent{op, serverFrame{kind, op.id, payload}}:
			return true
		}
	}
	failed := func() { send("error", []map[string]string{{"message": "operation unavailable"}}) }
	defer func() {
		if recover() != nil {
			failed()
		}
	}()
	query, release := withBudget(ctx)
	defer release()
	results, err := schema.Subscribe(query, req.Query, req.OperationName, req.Variables)
	if err != nil {
		failed()
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case result, ok := <-results:
			if !ok {
				send("complete", nil)
				return
			}
			resp, ok := result.(*graphql.Response)
			if !ok || resp == nil {
				failed()
				return
			}
			resp = checkedResponse(query, resp)
			if len(resp.Errors) > 0 && len(resp.Data) == 0 {
				send("error", resp.Errors)
				return
			}
			if !send("next", resp) {
				return
			}
		}
	}
}

func socketReader(ctx context.Context, c *websocket.Conn, in chan<- clientFrame) {
	defer close(in)
	c.SetReadLimit(requestLimit)
	extend := func(string) error { return c.SetReadDeadline(time.Now().Add(65 * time.Second)) }
	c.SetPongHandler(extend)
	_ = extend("")
	for {
		kind, p, err := c.ReadMessage()
		if err != nil {
			return
		}
		var frame clientFrame
		if kind != websocket.TextMessage || json.Unmarshal(p, &frame) != nil {
			frame = clientFrame{}
		}
		select {
		case <-ctx.Done():
			return
		case in <- frame:
		}
	}
}

// A single owner serializes writes, completion and ID reuse. An old resolver
// cannot deliver queued data to a new operation with the same client ID.
func serveSocket(lifetime context.Context, schema *graphql.Schema, c *websocket.Conn) {
	ctx, cancel := context.WithCancel(lifetime)
	defer cancel()
	in, out := make(chan clientFrame, 4), make(chan operationEvent)
	go socketReader(ctx, c, in)
	ops := map[string]*socketOperation{}
	ping := time.NewTicker(25 * time.Second)
	defer ping.Stop()
	init := time.NewTimer(5 * time.Second)
	defer init.Stop()
	ready := false
	write := func(frame serverFrame) bool {
		_ = c.SetWriteDeadline(time.Now().Add(4 * time.Second))
		return c.WriteJSON(frame) == nil
	}
	closeWith := func(code int, reason string) {
		_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason), time.Now().Add(time.Second))
	}
	for {
		select {
		case <-ctx.Done():
			closeWith(1001, "reader stopped")
			return
		case <-init.C:
			closeWith(4408, "Connection initialisation timeout")
			return
		case <-ping.C:
			if c.WriteControl(websocket.PingMessage, nil, time.Now().Add(3*time.Second)) != nil {
				return
			}
		case ev := <-out:
			if ops[ev.op.id] != ev.op {
				continue
			}
			if ev.frame.Type != "next" {
				ev.op.cancel()
				delete(ops, ev.op.id)
			}
			if !write(ev.frame) {
				return
			}
		case frame, ok := <-in:
			if !ok {
				return
			}
			if (frame.Type == "subscribe" || frame.Type == "complete") && (frame.ID == "" || len(frame.ID) > 128) {
				closeWith(4400, "Invalid operation ID")
				return
			}
			switch frame.Type {
			case "connection_init":
				if ready {
					closeWith(4429, "Too many initialisation requests")
					return
				}
				var payload map[string]any
				if len(frame.Payload) > 0 && json.Unmarshal(frame.Payload, &payload) != nil {
					closeWith(4400, "Invalid connection payload")
					return
				}
				init.Stop()
				ready = true
				if !write(serverFrame{Type: "connection_ack"}) {
					return
				}
			case "ping":
				if !write(serverFrame{Type: "pong", Payload: frame.Payload}) {
					return
				}
			case "pong":
			case "complete":
				if op := ops[frame.ID]; op != nil {
					op.cancel()
					delete(ops, frame.ID)
				}
			case "subscribe":
				if !ready {
					closeWith(4401, "Unauthorized")
					return
				}
				if ops[frame.ID] != nil {
					closeWith(4409, "Subscriber already exists")
					return
				}
				if len(ops) >= wsOperationLimit {
					if !write(serverFrame{"error", frame.ID, []map[string]string{{"message": "too many active operations"}}}) {
						return
					}
					continue
				}
				var req operationRequest
				if json.Unmarshal(frame.Payload, &req) != nil || strings.TrimSpace(req.Query) == "" {
					closeWith(4400, "Invalid operation")
					return
				}
				sub, stop := context.WithCancel(ctx)
				op := &socketOperation{frame.ID, stop}
				ops[op.id] = op
				go op.execute(sub, schema, req, out)
			default:
				closeWith(4400, "Invalid message")
				return
			}
		}
	}
}
