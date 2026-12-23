package main

import (
	"encoding/json"
	"fmt"
	"github.com/cometbft/cometbft/crypto/ed25519"
	mp "github.com/cometbft/cometbft/proto/tendermint/mempool"
	"github.com/cosmos/gogoproto/proto"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestObserveBatch(t *testing.T) {
	raw, err := proto.Marshal((&mp.Txs{Txs: [][]byte{[]byte("tx"), []byte("second")}}).Wrap())
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range []string{"a", "b"} {
		if err := receive(node, raw); err != nil {
			t.Fatal(err)
		}
		e := <-out
		if e.Node != node || e.NS <= 0 || len(e.Txs) != 2 || string(e.Txs[0]) != "tx" {
			t.Fatal(e)
		}
	}
	if receive("a", nil) == nil {
		t.Fatal("empty gossip accepted")
	}
}

// Opt-in smoke test against a locally forwarded pair of Comet ports.
func TestForwardedPeer(t *testing.T) {
	id := os.Getenv("TEST_PIN")
	if id == "" {
		t.Skip()
	}
	updates["test"] = make(chan head, 1)
	key := ed25519.GenPrivKey()
	go func() {
		err := follow("test", id, "127.0.0.1:29646", key)
		out <- event{Kind: "end", Error: fmt.Sprint(err)}
	}()
	deadline := time.After(60 * time.Second)
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-deadline:
			t.Fatal("no gossip")
		case e := <-out:
			t.Log(e.Kind, e.Error, len(e.Txs))
			if e.Kind == "end" {
				t.FailNow()
			}
			if e.Kind == "tx" {
				return
			}
		case <-ticker.C:
			r, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://127.0.0.1:29647/block")
			if err != nil {
				t.Fatal(err)
			}
			var v struct {
				Result struct {
					Block struct {
						Header struct {
							Height int64 `json:"height,string"`
						}
						Commit struct{ Round int32 } `json:"last_commit"`
					}
				}
			}
			err = json.NewDecoder(r.Body).Decode(&v)
			r.Body.Close()
			if err != nil || v.Result.Block.Header.Height < 1 {
				t.Fatal(err)
			}
			select {
			case updates["test"] <- head{v.Result.Block.Header.Height, v.Result.Block.Commit.Round}:
			default:
			}
		}
	}
}

func TestStableIdentity(t *testing.T) {
	dir := t.TempDir()
	a, err := identity(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := identity(dir)
	if err != nil || !a.Equals(b) {
		t.Fatal("unexpected key rotation", err)
	}
	if err := os.WriteFile(dir+"/observer.json", []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := identity(dir); err == nil {
		t.Fatal("accepted corrupt key")
	}
}
