package tx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os/exec"
	"path/filepath"
	"time"

	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	"github.com/cosmos/cosmos-sdk/crypto/keys/secp256k1"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	auth "github.com/cosmos/cosmos-sdk/x/auth/types"
	secp "github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"golang.org/x/crypto/sha3"
)

const injKeyURL = "/injective.crypto.v1beta1.ethsecp256k1.PubKey"

type network struct {
	prefix, denom string
	ethereum      bool
}

var networks = map[string]network{
	"secret-4":    {"secret", "uscrt", false},
	"phoenix-1":   {"terra", "uluna", false},
	"osmosis-1":   {"osmo", "uosmo", false},
	"injective-1": {"inj", "inj", true},
}

func keccak(data []byte) []byte {
	h := sha3.NewLegacyKeccak256()
	h.Write(data)
	return h.Sum(nil)
}

// Injective's public key has the same wire layout as secp256k1.PubKey,
// but uses an Ethereum address and its own protobuf type URL.
func (n network) publicKey(cfg Config, account *auth.BaseAccount) (*codectypes.Any, *secp.PublicKey, error) {
	if account == nil || account.Address != cfg.Address {
		return nil, nil, errors.New("account address mismatch")
	}
	var pk secp256k1.PubKey
	if cfg.PublicKey != "" {
		b, err := hex.DecodeString(cfg.PublicKey)
		if err != nil {
			return nil, nil, errors.New("public key must be hex")
		}
		pk.Key = b
	} else if account.PubKey == nil || pk.Unmarshal(account.PubKey.Value) != nil {
		return nil, nil, errors.New("no usable on-chain key, configure public_key")
	}
	key, err := secp.ParsePubKey(pk.Key)
	if err != nil || len(pk.Key) != 33 {
		return nil, nil, errors.New("invalid compressed secp256k1 public key")
	}
	w, err := codectypes.NewAnyWithValue(&pk)
	if err != nil {
		return nil, nil, err
	}
	address := []byte(pk.Address())
	if n.ethereum {
		w.TypeUrl = injKeyURL
		address = keccak(key.SerializeUncompressed()[1:])[12:]
	}
	if a := account.PubKey; a != nil && (w.TypeUrl != a.TypeUrl || !bytes.Equal(a.Value, w.Value)) {
		return nil, nil, errors.New("on-chain public key mismatch")
	}
	expected, err := bech32.ConvertAndEncode(n.prefix, address)
	if err != nil || cfg.Address != expected {
		return nil, nil, errors.New("signer does not match network and key")
	}
	return w, key, nil
}

type signatureBuffer []byte

func (b *signatureBuffer) Write(p []byte) (int, error) {
	if len(p) > 64-len(*b) {
		return 0, errors.New("signature too long")
	}
	*b = append(*b, p...)
	return len(p), nil
}

// Input is the raw SIGN_MODE_DIRECT SignDoc. Output must be exactly
// 64 bytes (R || S). The signer is responsible for its own spending policy.
func (n network) sign(ctx context.Context, path string, doc []byte, key *secp.PublicKey) ([]byte, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("absolute signer path required")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path)
	cmd.WaitDelay = time.Second
	cmd.Stdin = bytes.NewReader(doc)
	var sig signatureBuffer
	cmd.Stdout = &sig
	if err := cmd.Run(); err != nil || len(sig) != 64 {
		return nil, errors.New("external signer failed or returned invalid length")
	}
	hash := sha256.Sum256(doc)
	digest := hash[:]
	if n.ethereum {
		digest = keccak(doc)
	}
	var r, s secp.ModNScalar
	if r.SetByteSlice(sig[:32]) || s.SetByteSlice(sig[32:]) || s.IsOverHalfOrder() || !ecdsa.NewSignature(&r, &s).Verify(digest, key) {
		return nil, errors.New("invalid SIGN_MODE_DIRECT signature")
	}
	return sig, nil
}
