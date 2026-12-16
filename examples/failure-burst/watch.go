//go:build !wasip1

package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/PFC-Validator/pledge-streamer/signals"
)

func read(client *http.Client, after int64) (signals.Frame, error) {
	var frame signals.Frame
	path := "latest"
	if after > 0 {
		path = fmt.Sprintf("next?after=%d", after)
	}
	res, err := client.Get("http://127.0.0.1:8798/generators/burst/signals/" + path)
	if err != nil {
		return frame, err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 204:
		return frame, nil
	case 410:
		return frame, fmt.Errorf("gap after height %d, check the archive and restart at the tip", after)
	case 503:
		return frame, fmt.Errorf("no fresh block yet, retry after the reader catches up")
	case 200:
	default:
		return frame, fmt.Errorf("reader: %s", res.Status)
	}
	if err := json.NewDecoder(res.Body).Decode(&frame); err != nil {
		return frame, err
	}
	if frame.Chain != "phoenix-1" || frame.Generator != "burst" || frame.Height <= after || frame.Error != "" {
		return frame, fmt.Errorf("unexpected frame at %d on %s from %s: %s", frame.Height, frame.Chain, frame.Generator, frame.Error)
	}
	return frame, nil
}

func main() {
	client := &http.Client{Timeout: 6 * time.Second}
	var after int64
	for {
		f, err := read(client, after)
		if err != nil {
			log.Fatal(err)
		}
		if f.Height == 0 {
			continue
		}
		if after == 0 {
			log.Printf("watching Phoenix from height %d", f.Height)
		}
		var items []alert
		if err := json.Unmarshal(f.Items, &items); err != nil {
			log.Fatal(err)
		}
		for _, a := range items {
			fmt.Printf("%s #%d %s: %d/%d transactions failed\n", f.Chain, f.Height, a.Kind, a.Failed, a.Total)
		}
		after = f.Height
	}
}
