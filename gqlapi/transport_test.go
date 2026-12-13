package gqlapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	graphql "github.com/graph-gophers/graphql-go"
)

type transportFixture struct {
	stopped chan struct{}
}

func (*transportFixture) Echo(args struct{ Word string }) string { return args.Word }
func (f *transportFixture) Count(ctx context.Context, args struct{ Start int32 }) <-chan int32 {
	values := make(chan int32, 1)
	values <- args.Start
	go func() { <-ctx.Done(); close(values); f.stopped <- struct{}{} }()
	return values
}

func startTransport(t *testing.T) (*httptest.Server, *transportFixture, context.CancelFunc) {
	t.Helper()
	f := &transportFixture{stopped: make(chan struct{}, 16)}
	ctx, cancel := context.WithCancel(context.Background())
	schema := graphql.MustParseSchema(`
 schema { query: Query subscription: Subscription }
 type Query { echo(word: String!): String! }
 type Subscription { count(start: Int!): Int! }
 `, f)
	srv := httptest.NewServer(Transport(ctx, schema))
	t.Cleanup(srv.Close)
	t.Cleanup(cancel)
	return srv, f, cancel
}
func TestTransportHTTP(t *testing.T) {
	srv, _, _ := startTransport(t)
	query := `{"query":"query Echo($w:String!){a:echo(word:$w)}","operationName":"Echo","variables":{"w":"hello"}}`
	for _, test := range []struct {
		body, origin, mime string
		want               int
	}{
		{query, "", "application/json", 200},
		{query, srv.URL, "application/json; charset=utf-8", 200},
		{query, "https://other.example", "application/json", 403},
		{query, "", "text/plain", 415},
		{query + "{}", "", "application/json", 400},
		{strings.Repeat("x", requestLimit+1), "", "application/json", 413},
	} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/graphql", strings.NewReader(test.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", test.mime)
		if test.origin != "" {
			req.Header.Set("Origin", test.origin)
		}
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != test.want || res.Header.Get("Access-Control-Allow-Origin") != "" {
			t.Fatal(res.StatusCode, err)
		}
		if test.want == 200 && strings.TrimSpace(string(b)) != `{"data":{"a":"hello"}}` {
			t.Fatal(string(b))
		}
	}
}

func connectTransport(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()
	d := websocket.Dialer{Subprotocols: []string{wsProtocol}, HandshakeTimeout: 3 * time.Second}
	c, _, err := d.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/graphql", http.Header{"Origin": {srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if c.Subprotocol() != wsProtocol {
		t.Fatal(c.Subprotocol())
	}
	return c
}
func sendFrameTest(t *testing.T, c *websocket.Conn, kind, id string, payload any) {
	t.Helper()
	if err := c.WriteJSON(serverFrame{Type: kind, ID: id, Payload: payload}); err != nil {
		t.Fatal(err)
	}
}
func expectFrameTest(t *testing.T, c *websocket.Conn, kind, id string) string {
	t.Helper()
	var f clientFrame
	if err := c.ReadJSON(&f); err != nil {
		t.Fatal(err)
	}
	if f.Type != kind || f.ID != id {
		t.Fatalf("got %s %s: %s", f.Type, f.ID, f.Payload)
	}
	return string(f.Payload)
}

func TestTransportSocketLifecycle(t *testing.T) {
	srv, f, stop := startTransport(t)
	c := connectTransport(t, srv)
	sendFrameTest(t, c, "connection_init", "", nil)
	expectFrameTest(t, c, "connection_ack", "")
	subscribe := func(id string, n int) {
		t.Helper()
		sendFrameTest(t, c, "subscribe", id, map[string]any{"query": `subscription Count($n:Int!){count(start:$n)}`, "operationName": "Count", "variables": map[string]int{"n": n}})
	}
	subscribe("A", 11)
	if got := expectFrameTest(t, c, "next", "A"); got != `{"data":{"count":11}}` {
		t.Fatal(got)
	}
	subscribe("B", 22)
	if got := expectFrameTest(t, c, "next", "B"); got != `{"data":{"count":22}}` {
		t.Fatal(got)
	}
	sendFrameTest(t, c, "ping", "", map[string]string{"test": "yes"})
	if got := expectFrameTest(t, c, "pong", ""); got != `{"test":"yes"}` {
		t.Fatal(got)
	}
	sendFrameTest(t, c, "subscribe", "broken", map[string]string{"query": "subscription { missing }"})
	if got := expectFrameTest(t, c, "error", "broken"); !strings.Contains(got, "missing") {
		t.Fatal(got)
	}
	sendFrameTest(t, c, "complete", "A", nil)
	waitStopped := func() {
		t.Helper()
		select {
		case <-f.stopped:
		case <-time.After(2 * time.Second):
			t.Fatal("operation leaked")
		}
	}
	waitStopped()
	sendFrameTest(t, c, "subscribe", "A", map[string]string{"query": `{echo(word:"after")}`})
	if got := expectFrameTest(t, c, "next", "A"); got != `{"data":{"echo":"after"}}` {
		t.Fatal(got)
	}
	expectFrameTest(t, c, "complete", "A")
	stop()
	waitStopped()
	if _, _, err := c.ReadMessage(); !websocket.IsCloseError(err, 1001) {
		t.Fatal(err)
	}
}

func TestTransportSocketGuards(t *testing.T) {
	srv, _, _ := startTransport(t)
	u := "ws" + strings.TrimPrefix(srv.URL, "http") + "/graphql"
	d := websocket.Dialer{Subprotocols: []string{wsProtocol}}
	if c, res, err := d.Dial(u, http.Header{"Origin": {"https://other.example"}}); err == nil || res == nil || res.StatusCode != 403 {
		t.Fatal(c, res, err)
	}
	expectClose := func(c *websocket.Conn, code int) {
		t.Helper()
		if _, _, err := c.ReadMessage(); !websocket.IsCloseError(err, code) {
			t.Fatal(err)
		}
	}
	c := connectTransport(t, srv)
	sub := map[string]string{"query": "subscription {count(start:1)}"}
	sendFrameTest(t, c, "subscribe", "x", sub)
	expectClose(c, 4401)
	c = connectTransport(t, srv)
	sendFrameTest(t, c, "connection_init", "", nil)
	expectFrameTest(t, c, "connection_ack", "")
	sendFrameTest(t, c, "connection_init", "", nil)
	expectClose(c, 4429)
	c = connectTransport(t, srv)
	sendFrameTest(t, c, "connection_init", "", nil)
	expectFrameTest(t, c, "connection_ack", "")
	for i := 0; i < wsOperationLimit; i++ {
		id := string(rune('a' + i))
		sendFrameTest(t, c, "subscribe", id, sub)
		expectFrameTest(t, c, "next", id)
	}
	sendFrameTest(t, c, "subscribe", "overflow", sub)
	var errs []map[string]string
	if json.Unmarshal([]byte(expectFrameTest(t, c, "error", "overflow")), &errs) != nil || len(errs) == 0 {
		t.Fatal("missing operation capacity response")
	}
	sendFrameTest(t, c, "subscribe", "a", sub)
	expectClose(c, 4409)
}
