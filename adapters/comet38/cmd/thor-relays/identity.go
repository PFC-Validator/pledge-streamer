package main

import (
	stded "crypto/ed25519"
	"fmt"
	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/p2p"
	"os"
	"path/filepath"
)

// Only the observer transport identity lives here. Publish a complete file
// atomically, and never rotate an existing identity on a read failure.
func identity(dir string) (ed25519.PrivKey, error) {
	if dir == "" {
		return ed25519.GenPrivKey(), nil
	}
	path := filepath.Join(dir, "observer.json")
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		tmp, err := os.CreateTemp(dir, ".observer-*")
		if err != nil {
			return nil, err
		}
		defer os.Remove(tmp.Name())
		if err := tmp.Close(); err != nil {
			return nil, err
		}
		fresh := &p2p.NodeKey{PrivKey: ed25519.GenPrivKey()}
		if err := fresh.SaveAs(tmp.Name()); err != nil {
			return nil, err
		}
		if err := os.Link(tmp.Name(), path); err != nil && !os.IsExist(err) {
			return nil, err
		}
	}
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("unsafe observer key permissions")
	}
	saved, err := p2p.LoadNodeKey(path)
	if err != nil {
		return nil, err
	}
	key, ok := saved.PrivKey.(ed25519.PrivKey)
	if !ok || len(key) != stded.PrivateKeySize {
		return nil, fmt.Errorf("invalid observer key")
	}
	return key, nil
}
