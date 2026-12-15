package comet

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type commitRoundTrip func(*http.Request) (*http.Response, error)

func (f commitRoundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestReadCommitVotes(t *testing.T) {
	const base = "http://127.0.0.1:12345"
	const status = `{"result":{"node_info":{"network":"sample"},"sync_info":{"latest_block_height":"10","catching_up":false}}}`
	const pin = "/commit?height=9"
	const first = "/validators?height=9&page=1&per_page=100"
	const last = "/validators?height=9&page=2&per_page=100"
	var vals, sigs []string
	for i := 1; i <= 101; i++ {
		id := fmt.Sprintf("%040x", i)
		vals = append(vals, fmt.Sprintf(`{"address":%q}`, id))
		switch i {
		case 100:
			sigs = append(sigs, `{"block_id_flag":1,"validator_address":"","signature":null}`)
		case 101:
			sigs = append(sigs, fmt.Sprintf(`{"block_id_flag":3,"validator_address":%q,"signature":"YWJj"}`, id))
		default:
			sigs = append(sigs, fmt.Sprintf(`{"block_id_flag":2,"validator_address":%q,"signature":"YWJj"}`, strings.ToUpper(id)))
		}
	}
	page := func(rows []string) string {
		return fmt.Sprintf(`{"result":{"block_height":"9","count":%d,"total":"101","validators":[%s]}}`, len(rows), strings.Join(rows, ","))
	}
	commit := fmt.Sprintf(`{"result":{"canonical":true,"signed_header":{"header":{"chain_id":"sample","height":"9","time":"2026-01-01T00:00:00Z"},"commit":{"height":"9","block_id":{"hash":%q},"signatures":[%s]}}}}`, strings.Repeat("AA", 32), strings.Join(sigs, ","))
	data := map[string]string{"/status": status, pin: commit, first: page(vals[:100]), last: page(vals[100:])}
	c := &http.Client{Transport: commitRoundTrip(func(req *http.Request) (*http.Response, error) {
		path := req.URL.RequestURI()
		body, ok := data[path]
		if !ok || req.Method != "GET" || req.URL.Host != "127.0.0.1:12345" {
			t.Fatalf("unexpected request %s", req.URL)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	v, err := ReadCommitVotes(context.Background(), c, base, "sample")
	if err != nil || v.Height != 9 || v.Mode != "external" || len(v.Validators) != 101 || *v.Syncing || v.AsOf.Format(time.RFC3339) != "2026-01-01T00:00:00Z" {
		t.Fatalf("bad sample %+v %v", v, err)
	}
	for i, val := range v.Validators {
		if val.Validator != fmt.Sprintf("%040X", i+1) || *val.Committed != (i < 99) {
			t.Fatal(i, val)
		}
	}
	raw, _ := json.Marshal(v)
	for _, field := range []string{"signature", "peer", "seen_at", "proposer"} {
		if strings.Contains(string(raw), field) {
			t.Fatal(field)
		}
	}
	for _, tc := range []struct{ name, path, old, new string }{
		{"wrong network", "/status", "sample", "other"},
		{"missing sync flag", "/status", "catching_up", "other"},
		{"seen commit", pin, "true", "false"},
		{"wrong header chain", pin, "sample", "other"},
		{"wrong header height", pin, `"height":"9"`, `"height":"8"`},
		{"wrong commit height", pin, `"commit":{"height":"9"`, `"commit":{"height":"8"`},
		{"invalid signature", pin, "YWJj", ""},
		{"absent with signature", pin, `"block_id_flag":2`, `"block_id_flag":1`},
		{"unknown flag", pin, `"block_id_flag":2`, `"block_id_flag":4`},
		{"wrong page height", last, `"block_height":"9"`, `"block_height":"8"`},
		{"wrong total", last, "101", "102"},
		{"wrong count", last, `"count":1`, `"count":0`},
		{"wrong validator", last, "0065", "0066"},
		{"duplicate absent validator", first, "0064", "0063"},
		{"oversize", first, "validators", strings.Repeat("a", 1<<20)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := data[tc.path]
			defer func() { data[tc.path] = original }()
			data[tc.path] = strings.Replace(original, tc.old, tc.new, 1)
			if _, err := ReadCommitVotes(context.Background(), c, base, "sample"); err == nil {
				t.Fatal("accepted invalid commit")
			}
		})
	}
}

func TestCommitRPCOrigins(t *testing.T) {
	calls := 0
	c := &http.Client{Transport: commitRoundTrip(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 302, Header: http.Header{"Location": {"http://example.invalid"}}, Body: http.NoBody}, nil
	})}
	for _, base := range []string{"http://example.invalid:12345", "http://user@127.0.0.1:12345", "http://127.0.0.1:12345/path", "http://127.0.0.1:12345?query", "http://127.0.0.1:12345"} {
		if _, err := ReadCommitVotes(context.Background(), c, base, "sample"); err == nil {
			t.Fatal("accepted", base)
		}
	}
	if calls != 1 {
		t.Fatalf("expected only one local call, got %d", calls)
	}
}
