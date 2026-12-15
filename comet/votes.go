package comet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// CommitVotes describes a canonical commit recorded by a trusted local node.
// AsOf is the signed header's block time. A commit contains no peer or local
// receipt information. This reader does not independently verify signatures.
type CommitVotes struct {
	Mode       string            `json:"mode"`
	Chain      string            `json:"chain"`
	Height     int64             `json:"height"`
	AsOf       time.Time         `json:"as_of"`
	Syncing    *bool             `json:"syncing"`
	Validators []CommitValidator `json:"validators"`
}

// CommitValidator identifies a consensus address, independent of account key type.
// Committed is false for absent signatures and precommits for nil.
type CommitValidator struct {
	Validator string `json:"validator"`
	Committed *bool  `json:"committed"`
}

const maxCommitValidators = 512

var errCommit = errors.New("invalid local commit data")

// Validate checks the projected wire format. The caller chooses a freshness limit.
func (v CommitVotes) Validate(chain string) error {
	if chain == "" || v.Mode != "external" || v.Chain != chain || v.Height < 1 || v.AsOf.IsZero() ||
		v.Syncing == nil || len(v.Validators) == 0 || len(v.Validators) > maxCommitValidators {
		return errCommit
	}
	active := make(map[string]bool, len(v.Validators))
	signed := false
	for _, row := range v.Validators {
		id := row.Validator
		if !validHex(id, 20) || strings.ToUpper(id) != id || active[id] || row.Committed == nil {
			return errCommit
		}
		active[id] = true
		signed = signed || *row.Committed
	}
	if !signed {
		return errCommit
	}
	return nil
}

// ReadCommitVotes pins the commit and every validators page to the height
// before the local tip. At the tip Comet may only have a noncanonical seen
// commit. Only loopback HTTP is allowed, with no cookie jar or redirects.
func ReadCommitVotes(ctx context.Context, c *http.Client, baseURL string, chain string) (CommitVotes, error) {
	u, err := url.Parse(baseURL)
	if err != nil || c == nil || chain == "" || u.Scheme != "http" || u.Hostname() != "127.0.0.1" ||
		u.Port() == "" || baseURL != "http://127.0.0.1:"+u.Port() {
		return CommitVotes{}, errors.New("expected local RPC origin")
	}
	local := &http.Client{Transport: c.Transport, Timeout: c.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if local.Transport == nil {
		local.Transport = &http.Transport{DisableKeepAlives: true}
	}
	get := func(path string, dst any) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+path, nil)
		if err != nil {
			return err
		}
		r, err := local.Do(req)
		if err != nil {
			return err
		}
		defer r.Body.Close()
		const limit = 1 << 20
		if r.StatusCode != http.StatusOK || r.ContentLength > limit {
			return errCommit
		}
		data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		var reply struct {
			Result json.RawMessage
			Error  json.RawMessage
		}
		if err != nil || len(data) > limit || json.Unmarshal(data, &reply) != nil || (reply.Error != nil && string(reply.Error) != "null") || json.Unmarshal(reply.Result, dst) != nil {
			return errCommit
		}
		return nil
	}
	var status struct {
		Node struct{ Network string } `json:"node_info"`
		Sync struct {
			Height   int64 `json:"latest_block_height,string"`
			Catching *bool `json:"catching_up"`
		} `json:"sync_info"`
	}
	if err := get("/status", &status); err != nil {
		return CommitVotes{}, err
	}
	if status.Node.Network != chain || status.Sync.Height < 2 || status.Sync.Catching == nil {
		return CommitVotes{}, errCommit
	}
	h := status.Sync.Height - 1
	var result struct {
		Canonical bool
		Signed    struct {
			Header struct {
				Height int64  `json:"height,string"`
				Chain  string `json:"chain_id"`
				Time   time.Time
			}
			Commit struct {
				Height     int64                 `json:"height,string"`
				BlockID    struct{ Hash string } `json:"block_id"`
				Signatures []struct {
					Flag      json.Number `json:"block_id_flag"`
					Address   string      `json:"validator_address"`
					Signature []byte
				}
			}
		} `json:"signed_header"`
	}
	if err := get(fmt.Sprintf("/commit?height=%d", h), &result); err != nil {
		return CommitVotes{}, err
	}
	header, commit := result.Signed.Header, result.Signed.Commit
	total := len(commit.Signatures)
	if !result.Canonical || header.Chain != chain || header.Height != h || commit.Height != h ||
		!validHex(commit.BlockID.Hash, 32) || total < 1 || total > maxCommitValidators {
		return CommitVotes{}, errCommit
	}
	v := CommitVotes{Mode: "external", Chain: chain, Height: h, AsOf: header.Time, Syncing: status.Sync.Catching}
	const pageSize = 100
	for page := 1; len(v.Validators) < total; page++ {
		var set struct {
			Height       int64 `json:"block_height,string"`
			Count, Total json.Number
			Validators   []struct{ Address string }
		}
		path := fmt.Sprintf("/validators?height=%d&page=%d&per_page=%d", h, page, pageSize)
		if err := get(path, &set); err != nil {
			return CommitVotes{}, err
		}
		n, errN := set.Count.Int64()
		t, errT := set.Total.Int64()
		if errN != nil || errT != nil || set.Height != h || t != int64(total) || n != int64(len(set.Validators)) ||
			len(set.Validators) != min(pageSize, total-len(v.Validators)) {
			return CommitVotes{}, errCommit
		}
		for _, val := range set.Validators {
			id := strings.ToUpper(val.Address)
			sig := commit.Signatures[len(v.Validators)]
			committed := false
			switch sig.Flag {
			case "1": // absent
				if sig.Address != "" || len(sig.Signature) != 0 {
					return CommitVotes{}, errCommit
				}
			case "2", "3": // committed block or nil
				if strings.ToUpper(sig.Address) != id || len(sig.Signature) == 0 {
					return CommitVotes{}, errCommit
				}
				committed = sig.Flag == "2"
			default:
				return CommitVotes{}, errCommit
			}
			v.Validators = append(v.Validators, CommitValidator{Validator: id, Committed: &committed})
		}
	}
	if err := v.Validate(chain); err != nil {
		return CommitVotes{}, err
	}
	return v, nil
}
