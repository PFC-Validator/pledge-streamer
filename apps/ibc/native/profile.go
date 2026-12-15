package native

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

// Profile fixes both ends of the mTLS link, including the chain-specific
// loopback port used by readiness checks and the operator console.
type Profile struct {
	Chain, Slug                         string
	Server, Prefix, FeedPort, ClientDir string
	Height                              int64
	Hash                                string
}

func ForChain(chain string) (Profile, error) {
	p := Profile{Chain: chain, Slug: chain, Server: chain + "-native", Prefix: "/v1/" + chain + "/", ClientDir: "/run/native-" + chain}
	switch chain {
	case ibc.Pledge2Chain:
		p.Slug, p.Server, p.Prefix, p.FeedPort, p.ClientDir = ibc.Pledge2Slug, Server, Prefix, "8873", "/run/native"
		p.Height, p.Hash = ibc.Pledge2Height, ibc.Pledge2Hash
	case "provider":
		p.FeedPort, p.Height, p.Hash = "8871", 20260101, "AA95386305EE0CE37F09608982CACDB454231B8A058E843078875EB4547A89DE"
	case "osmo-test-5":
		p.FeedPort, p.Height, p.Hash = "8872", 83778783, "D9665E9229F7833A7270A19366AEBFAA54CDA20EEF5BBFFA4EC54D3A370E7EF6"
	default:
		return Profile{}, errors.New("unsupported embedded chain")
	}
	return p, nil
}

// Pinned reads a deployment-specific checkpoint once at startup. A snapshot
// can start after the built-in height. Its operator must independently verify
// a newer header and mount the same file on the host and worker. The shared
// Pledge chain ID always requires the compiled fork checkpoint.
func Pinned(chain string) (Profile, error) {
	return pinned(chain, "/run/anchors")
}
func pinned(chain, dir string) (Profile, error) {
	p, err := ForChain(chain)
	if err != nil {
		return Profile{}, err
	}
	data, err := os.ReadFile(filepath.Join(dir, chain+".json"))
	if os.IsNotExist(err) {
		return p, nil
	}
	if err != nil {
		return Profile{}, err
	}
	var pin struct {
		Chain  string `json:"chain_id"`
		Height int64  `json:"height"`
		Hash   string `json:"hash"`
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(&pin) != nil || d.Decode(new(any)) != io.EOF || pin.Chain != chain || pin.Height < p.Height || chain == ibc.Pledge2Chain {
		return Profile{}, errors.New("invalid embedded checkpoint override")
	}
	hash, err := hex.DecodeString(pin.Hash)
	if err != nil || len(hash) != 32 || bytes.Equal(hash, make([]byte, 32)) || pin.Hash != strings.ToUpper(pin.Hash) || (pin.Height == p.Height && pin.Hash != p.Hash) {
		return Profile{}, errors.New("invalid embedded checkpoint hash")
	}
	p.Height, p.Hash = pin.Height, pin.Hash
	return p, nil
}
