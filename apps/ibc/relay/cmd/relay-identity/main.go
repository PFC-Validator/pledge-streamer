// relay-identity runs once in an isolated init container. Only the public
// simulation config is shared with the relay worker.
package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"github.com/cosmos/cosmos-sdk/crypto/keys/secp256k1"
	"github.com/cosmos/cosmos-sdk/types/bech32"
)

func loadKey(dir string) (*secp256k1.PrivKey, error) {
	path := filepath.Join(dir, "fee.key")
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		key := secp256k1.GenPrivKey()
		var tmp *os.File
		tmp, err = os.CreateTemp(dir, ".new-key-")
		if err != nil {
			return nil, err
		}
		defer os.Remove(tmp.Name())
		if _, err = tmp.Write(key.Key); err == nil {
			err = tmp.Sync()
		}
		closeErr := tmp.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if err = os.Link(tmp.Name(), path); err != nil {
			return nil, err
		}
		d, err := os.Open(dir)
		if err != nil {
			return nil, err
		}
		defer d.Close()
		if err = d.Sync(); err != nil {
			return nil, err
		}
		raw, err = os.ReadFile(path)
	}
	if err != nil || len(raw) != 32 {
		return nil, errors.New("invalid fee key")
	}
	return &secp256k1.PrivKey{Key: raw}, nil
}

func configure(cfg *relay.Config, dir string) error {
	prefix := map[string]string{"secret-4": "secret", "phoenix-1": "terra"}[cfg.Chain]
	tx := cfg.Tx
	if prefix == "" || tx == nil || tx.ChainID != cfg.Chain || tx.Broadcast || tx.Signer != "" {
		return errors.New("expected simulation profile")
	}
	key, err := loadKey(dir)
	if err != nil {
		return err
	}
	pub := key.PubKey()
	addr, err := bech32.ConvertAndEncode(prefix, pub.Address())
	if err != nil {
		return err
	}
	if tx.Address != "" && tx.Address != addr {
		return errors.New("fee wallet changed")
	}
	tx.Address = addr
	tx.PublicKey = hex.EncodeToString(pub.Bytes())
	// Verify key possession on a fixed non-transaction challenge.
	challenge := []byte("streamer relay fee identity " + cfg.Chain)
	sig, err := key.Sign(challenge)
	if err != nil || !pub.VerifySignature(challenge, sig) {
		return errors.New("identity self-test failed")
	}
	return tx.Validate()
}

func main() {
	raw, err := os.ReadFile("/profile/relay.json")
	if err != nil {
		log.Fatal(err)
	}
	var cfg relay.Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&cfg); err != nil {
		log.Fatal(err)
	}
	if err = configure(&cfg, "/key"); err != nil {
		log.Fatal(err)
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		log.Fatal(err)
	}
	if err = os.WriteFile("/public/relay.json", data, 0644); err != nil {
		log.Fatal(err)
	}
	log.Printf("verified fee identity chain=%s address=%s public_key=%s", cfg.Chain, cfg.Tx.Address, cfg.Tx.PublicKey)
}
