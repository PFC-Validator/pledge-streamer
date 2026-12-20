// Package archivefeed defines the read-only handoff between a native chain
// application and a separately restartable archive writer.
package archivefeed

import (
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"strings"

	"github.com/PFC-Validator/pledge-streamer/archive"
)

const MaxPair = 128 << 20
const MaxCapture = 24 << 20

// The checkpoint is immutable. Base and Tip move with pruning and consensus.
type Head struct {
	Lane          archive.Lane `json:"lane"`
	Base          int64        `json:"base"`
	Tip           int64        `json:"tip"`
	LiveFrom      int64        `json:"live_from"`
	LocalFillFrom int64        `json:"local_fill_from"`
	Profile       string       `json:"profile"`
	AGE           bool         `json:"age"`
}
type Pair struct {
	Block   json.RawMessage `json:"block"`
	Results json.RawMessage `json:"results"`
}
type Capture struct {
	Height  int64           `json:"height"`
	Hash    []byte          `json:"hash"`
	Root    []byte          `json:"root"`
	Profile string          `json:"profile"`
	Changes json.RawMessage `json:"changes"`
}

// Origin accepts explicit HTTPS sources and plaintext on numeric loopback.
func Origin(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") {
		return nil, errors.New("expected a reader origin without credentials, query or path")
	}
	if u.Scheme == "https" || (u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback() && u.Port() != "") {
		return u, nil
	}
	return nil, errors.New("use HTTPS or a loopback reader with explicit port")
}

// Allowed distinguishes a tenant slug from its consensus network. Pledge
// rehearsals can share a chain ID but never a database or checkpoint.
func Allowed(slug, chain string) bool {
	switch slug {
	case "verona":
		return chain == "xion-mainnet-1"
	case "phoenix-1":
		return chain == slug
	case "pledge-1", "pledge-2", "pledge-3":
		return chain == slug || chain == "pledgeway-rehearsal-1"
	}
	return false
}
