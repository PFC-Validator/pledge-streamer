package main

import (
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// A header is only a wake-up. Recheck identity, sync and height on HTTP.
func watchHeaders(url string, wake chan<- struct{}) {
	for {
		if err := subscribe(url, wake); err != nil {
			log.Print("header stream interrupted; using status watchdog")
		}
		time.Sleep(5 * time.Second)
	}
}
func subscribe(url string, wake chan<- struct{}) error {
	d := websocket.Dialer{HandshakeTimeout: 3 * time.Second}
	c, _, err := d.Dial("ws"+strings.TrimPrefix(strings.TrimSuffix(url, "/"), "http")+"/websocket", nil)
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetReadLimit(1 << 20)
	c.SetWriteDeadline(time.Now().Add(time.Second))
	if err = c.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "subscribe", "params": map[string]string{"query": "tm.event='NewBlockHeader'"}}); err != nil {
		return err
	}
	for {
		c.SetReadDeadline(time.Now().Add(20 * time.Second))
		var msg struct {
			Result struct{ Query string }
			Error  any
		}
		if err = c.ReadJSON(&msg); err != nil {
			return err
		}
		if msg.Error != nil {
			return http.ErrNotSupported
		}
		if msg.Result.Query == "tm.event='NewBlockHeader'" {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
	}
}

// Comet's local scheduled start, not a proposer deadline or inclusion promise.
func nextStart(height int64) *time.Time {
	var state struct {
		Result struct {
			Round struct {
				Step  string    `json:"height/round/step"`
				Start time.Time `json:"start_time"`
			} `json:"round_state"`
		}
	}
	if request(*comet+"/consensus_state", nil, &state) != nil {
		return nil
	}
	r := state.Result.Round
	if !strings.HasPrefix(r.Step, strconv.FormatInt(height+1, 10)+"/0/") || r.Start.IsZero() {
		return nil
	}
	return &r.Start
}

type feed struct {
	mu      sync.Mutex
	height  int64
	body    []byte
	changed chan struct{}
}

func (f *feed) publish(height int64, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.changed != nil {
		close(f.changed)
	}
	f.changed = make(chan struct{})
	f.height, f.body = height, body
}
func (f *feed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
	f.mu.Lock()
	if after > 0 && after == f.height {
		timeout := 1800 * time.Millisecond
		if r.URL.Query().Get("wait") == "block" {
			timeout = 12 * time.Second
		}
		changed := f.changed
		f.mu.Unlock()
		select {
		case <-r.Context().Done():
			return
		case <-time.After(timeout):
			w.WriteHeader(http.StatusNoContent)
			return
		case <-changed:
		}
		f.mu.Lock()
	}
	data := f.body
	f.mu.Unlock()
	if data == nil {
		w.WriteHeader(503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}
