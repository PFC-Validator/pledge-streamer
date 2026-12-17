package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/votes"
	proto "github.com/cometbft/cometbft/api/cometbft/types/v1"
	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/types"
)

func TestSignatureAndAttribution(t *testing.T) {
	k := ed25519.GenPrivKey()
	addr := k.PubKey().Address()
	val := validator{Address: addr.String()}
	val.PK.Value = k.PubKey().Bytes()
	set := []validator{val}
	o := observer{node: node{chain: "lab"}}
	o.book.Refresh([]string{val.Address})
	now := time.Now().UTC()
	v := &types.Vote{Height: 52, Round: 1, Type: proto.PrevoteType, Timestamp: now, ValidatorAddress: addr}
	v.Signature, _ = k.Sign(types.VoteSignBytes("other", v.ToProto()))
	s := sample{v, now, "first"}
	if o.accept(s, set) {
		t.Fatal("wrong chain")
	}
	v.Signature, _ = k.Sign(types.VoteSignBytes("lab", v.ToProto()))
	if !o.accept(s, set) {
		t.Fatal("valid vote")
	}
	s.peer = "second"
	o.accept(s, set)
	if o.book.Relay(val.Address, 51, now) != "first" {
		t.Fatal("lost first relay")
	}
	v.ValidatorIndex = 1
	if o.accept(s, set) {
		t.Fatal("bad index")
	}
	v.ValidatorIndex = 0
	v.Height++
	if o.accept(s, set) {
		t.Fatal("modified vote")
	}
	w := httptest.NewRecorder()
	o.book.Index().WriteObserver(w, "lab", "test", 51, false, votes.Names{}, 4)
	var result struct {
		Mode       string
		Peers      int `json:"observer_peers"`
		Validators []struct {
			Eligible bool `json:"relay_eligible"`
			Fresh    bool
		}
	}
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Mode != "observer" || result.Peers != 4 || len(result.Validators) != 1 || result.Validators[0].Eligible || !result.Validators[0].Fresh {
		t.Fatal(w.Body.String())
	}
	o.tip.Store(&head{at: now.Add(-10 * time.Second)})
	w = httptest.NewRecorder()
	o.serve(w, nil)
	if w.Code != 503 {
		t.Fatal("stale head reported healthy")
	}
}

func TestCandidates(t *testing.T) {
	r := remote{IP: "8.8.8.8"}
	r.Info.ID = "0123456789012345678901234567890123456789"
	r.Info.Address = "tcp://127.0.0.1:26656"
	r.Info.Network = "lab"
	if a := r.candidate("lab", 26656); a == nil || a.IP.String() != r.IP {
		t.Fatal("expected actual socket IP")
	}
	if r.candidate("other", 26656) != nil || r.candidate("lab", 1234) != nil {
		t.Fatal("wrong network or port")
	}
	for _, ip := range []string{"127.0.0.1", "10.1.1.1", "172.16.1.1", "169.254.169.254", "100.64.0.1", "192.168.0.1", "::1", "host.invalid"} {
		r.IP = ip
		if r.candidate("lab", 26656) != nil {
			t.Fatal(ip)
		}
	}
}

func TestPinnedSet(t *testing.T) {
	var validators []validator
	for range 2 {
		pk := ed25519.GenPrivKey().PubKey()
		v := validator{Address: pk.Address().String()}
		v.PK.Value = pk.Bytes()
		v.PK.Type = "tendermint/PubKeyEd25519"
		validators = append(validators, v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		idx, _ := strconv.Atoi(q.Get("page"))
		key := validators[min(1, idx-1)]
		if q.Get("height") == "54" {
			key = validators[0]
		}
		h := "52"
		if q.Get("height") == "54" {
			h = "54"
		}
		json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"block_height": h, "total": "2", "validators": []any{map[string]any{"address": key.Address, "pub_key": key.PK}}}})
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	port, _ := strconv.Atoi(u.Port())
	n := node{client: srv.Client(), rpc: port}
	for _, h := range []int64{52, 53, 54} {
		t.Run(fmt.Sprint(h), func(t *testing.T) {
			set, err := n.validators(t.Context(), h)
			if (err == nil) != (h == 52) || h == 52 && len(set) != 2 {
				t.Fatal(set, err)
			}
		})
	}
}

func TestBookFiltersAndDeduplicates(t *testing.T) {
	row := func(ip string, port int) string {
		return fmt.Sprintf(`{"addr":{"id":"%040x","ip":%q,"port":%d}}`, 42, ip, port)
	}
	raw := `{"addrs":[` + strings.Join([]string{row("8.8.8.8", 26656), row("8.8.8.8", 26656), row("127.0.0.1", 26656), row("192.168.0.1", 26656), row("1.1.1.1", 80), "{}"}, ",") + `]}`
	addrs, err := readBook(strings.NewReader(raw), 26656)
	if err != nil || len(addrs) != 1 || addrs[0].IP.String() != "8.8.8.8" {
		t.Fatal(err, addrs)
	}
	if _, err = readBook(strings.NewReader(raw[:12]), 26656); err == nil {
		t.Fatal("partial address book accepted")
	}
}
