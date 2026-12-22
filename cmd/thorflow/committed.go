package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"
)

// Local non-voting host only. Its NewBlock callback checks chain, validator
// exclusion, sync, and loads the post-commit root from the durable store.
type commit struct {
	Chain  string    `json:"chain_id"`
	Height int64     `json:"height"`
	Hash   string    `json:"hash"`
	Root   string    `json:"app_hash"`
	Time   time.Time `json:"block_time"`
}

func (h commit) valid(after int64, now time.Time) bool {
	age := now.Sub(h.Time)
	return h.Chain == "thorchain-1" && h.Height >= 29066003 && h.Height > after && validID.MatchString(h.Hash) && validID.MatchString(h.Root) && age >= -2*time.Second && age < 30*time.Second
}
func readCommit(c *http.Client, port int, after int64) (commit, error) {
	var h commit
	r, err := http.NewRequest("GET", fmt.Sprintf("http://127.0.0.1:%d/next?after=%d", port, after), nil)
	if err != nil {
		return h, err
	}
	r.Host = "127.0.0.1:8804"
	resp, err := c.Do(r)
	if err != nil {
		return h, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 204 {
		return h, nil
	}
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&h) != nil || !h.valid(after, time.Now()) {
		return commit{}, errors.New("invalid local committed head")
	}
	return h, nil
}
func (t *tracker) follow(current *feed, port int) {
	c := client
	c.Timeout = 17 * time.Second
	var after int64
	for {
		if !t.anchored {
			var head snapshot
			if t.head(&head) != "live" {
				time.Sleep(time.Second)
				continue
			}
		}
		h, err := readCommit(&c, port, after)
		if err != nil {
			current.publish(0, nil)
			log.Print("local committed feed unavailable")
			time.Sleep(time.Second)
			continue
		}
		if h.Height == 0 {
			current.publish(0, nil)
			continue
		}
		s := t.sample("", "committed", &h)
		b, _ := json.Marshal(s)
		current.publish(s.Height, b)
		after = h.Height
	}
}
