package comet38

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	cjson "github.com/cometbft/cometbft/libs/json"
	"github.com/cometbft/cometbft/rpc/core"
	ct "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/cometbft/cometbft/types"
)

// The signed header is immutable. The witness advances periodically so a
// restart can check continuity against the retained local block store even
// after pruning removes the original pin. No RPC or alternate trust root.
type retainedPin struct {
	Genesis       string           `json:"genesis"`
	Node          string           `json:"node"`
	WitnessHeight int64            `json:"witness_height"`
	WitnessHash   string           `json:"witness_hash"`
	Signed        *ct.ResultCommit `json:"signed"`
}

func genesisFingerprint(doc *types.GenesisDoc) (string, error) {
	// Avoid a second genesis-sized allocation. Hash the initial app state
	// separately, omitting only insignificant JSON whitespace. Comet can
	// compact the raw message when caching a genesis file in its database.
	meta := *doc
	meta.AppState = nil
	data, err := cjson.Marshal(meta)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write(data)
	raw := doc.AppState
	start := 0
	quoted, escape := false, false
	for i, b := range raw {
		if escape {
			escape = false
			continue
		}
		if quoted && b == '\\' {
			escape = true
			continue
		}
		if b == '"' {
			quoted = !quoted
			continue
		}
		if !quoted && (b == ' ' || b == '\n' || b == '\t' || b == '\r') {
			if i > start {
				h.Write(raw[start:i])
			}
			start = i + 1
		}
	}
	h.Write(raw[start:])
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func loadPin(file string, env *core.Environment, p native.Profile, haveBlock bool) (*retainedPin, error) {
	if env.GenDoc == nil || env.GenDoc.ChainID != p.Chain {
		return nil, errors.New("missing or incorrect reader genesis")
	}
	genesis, err := genesisFingerprint(env.GenDoc)
	if err != nil {
		return nil, err
	}
	node := fmt.Sprintf("%X", env.PubKey.Bytes())
	saved := &retainedPin{Genesis: genesis, Node: node}
	if haveBlock {
		saved.Signed, err = env.Commit(nil, &p.Height)
		if err != nil {
			return nil, err
		}
	} else {
		saved = new(retainedPin)
		f, err := os.Open(file)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		const max = 16 << 20
		data, err := io.ReadAll(io.LimitReader(f, max+1))
		if err != nil || len(data) > max || cjson.Unmarshal(data, saved) != nil || saved.Node != node || saved.Genesis != genesis {
			return nil, errors.New("invalid or foreign retained pin")
		}
		if saved.WitnessHeight < p.Height || saved.WitnessHeight > env.BlockStore.Height() {
			return nil, errors.New("invalid continuity height")
		}
		witness := env.BlockStore.LoadBlockMeta(saved.WitnessHeight)
		if witness == nil || witness.Header.ChainID != p.Chain || witness.Header.Height != saved.WitnessHeight || witness.BlockID.Hash.String() != saved.WitnessHash || witness.Header.Hash().String() != saved.WitnessHash {
			return nil, errors.New("missing or conflicting continuity witness, mount a new trusted checkpoint")
		}
	}
	c := saved.Signed
	if c == nil || c.Header == nil || c.Commit == nil || c.Height != p.Height || c.SignedHeader.ValidateBasic(p.Chain) != nil || c.Header.Hash().String() != p.Hash || c.Commit.BlockID.Hash.String() != p.Hash {
		return nil, errors.New("invalid signed reader checkpoint")
	}
	return saved, nil
}

func (pin *retainedPin) persist(file string, env *core.Environment) error {
	s, err := env.StateStore.Load()
	if err != nil {
		return err
	}
	if s.LastBlockHeight < pin.Signed.Height || s.LastBlockHeight < pin.WitnessHeight || s.ChainID != pin.Signed.ChainID || s.Validators == nil || s.Validators.HasAddress(env.PubKey.Address()) {
		return errors.New("invalid reader state while retaining checkpoint")
	}
	if pin.WitnessHeight > 0 {
		prior := env.BlockStore.LoadBlockMeta(pin.WitnessHeight)
		if prior == nil || prior.Header.ChainID != s.ChainID || prior.Header.Height != pin.WitnessHeight || prior.Header.Hash().String() != pin.WitnessHash || prior.BlockID.Hash.String() != pin.WitnessHash {
			return errors.New("reader continuity lost")
		}
	}
	tip := env.BlockStore.LoadBlockMeta(s.LastBlockHeight)
	if tip == nil || tip.Header.ChainID != s.ChainID || tip.Header.Height != s.LastBlockHeight || tip.Header.Hash().String() != s.LastBlockID.Hash.String() || !tip.BlockID.Equals(s.LastBlockID) {
		return errors.New("reader state and block store disagree")
	}
	if s.LastBlockHeight == pin.WitnessHeight {
		return nil
	}
	pin.WitnessHeight, pin.WitnessHash = s.LastBlockHeight, tip.BlockID.Hash.String()
	data, err := cjson.Marshal(pin)
	if err != nil {
		return err
	}
	dir := filepath.Dir(file)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".pin-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), file); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (pin *retainedPin) maintain(ctx context.Context, file string, env *core.Environment) error {
	tick := time.NewTicker(5 * time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			if err := pin.persist(file, env); err != nil {
				return err
			}
		}
	}
}
