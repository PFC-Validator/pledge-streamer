package txwire

import (
	"encoding/json"
	"strconv"
	"strings"
)

const execURL = "/cosmos.authz.v1beta1.MsgExec"
const maxDepth = 8
const maxMessages = 1024

type Path struct {
	Message
	Indices    []int32
	Grantees   []string
	ProposalID string
}

// Paths returns a preorder traversal. Only authz MsgExec contains messages
// dispatched by this transaction. Governance proposals describe future intent.
// Partial decoding is reported separately from transaction success.
func Paths(raw []byte) ([]Path, bool) {
	tx, ok := parseWire(raw)
	if !ok || tx.last(1) == nil {
		return nil, false
	}
	body, ok := parseWire(tx.last(1))
	if !ok {
		return nil, false
	}
	var paths []Path
	complete := true
	var walk func([][]byte, []int32, []string)
	walk = func(messages [][]byte, parent []int32, grants []string) {
		for i, encoded := range messages {
			if len(paths) >= maxMessages || len(parent) >= maxDepth {
				complete = false
				return
			}
			msg, ok := parseWire(encoded)
			url := msg.str(1)
			if !ok || url == "" || len(url) > 512 {
				complete = false
				continue
			}
			bytes := msg.last(2)
			indices := append(append([]int32{}, parent...), int32(i))
			p := Path{Message: decodeMessage(url, bytes), Indices: indices, Grantees: grants}
			var children [][]byte
			switch url {
			case execURL:
				fields, valid := parseWire(bytes)
				p.Sender = fields.str(1)
				if !valid || p.Sender == "" || len(p.Sender) > 256 || len(fields.bytes[2]) == 0 {
					complete = false
					p.Sender = ""
				} else {
					children = fields.bytes[2]
					p.Body, _ = json.Marshal(map[string]any{"@type": url, "grantee": p.Sender})
				}
			case "/cosmos.gov.v1.MsgVote", "/cosmos.gov.v1beta1.MsgVote", "/cosmos.gov.v1.MsgVoteWeighted", "/cosmos.gov.v1beta1.MsgVoteWeighted":
				fields, valid := parseWire(bytes)
				p.Sender = fields.str(2)
				if valid && fields.uints[1] != 0 && p.Sender != "" {
					p.ProposalID = strconv.FormatUint(fields.uints[1], 10)
					data := map[string]any{"@type": url, "voter": p.Sender, "proposal_id": p.ProposalID, "metadata": fields.str(4)}
					if strings.HasSuffix(url, "Weighted") {
						var options []map[string]any
						for _, opt := range fields.bytes[3] {
							o, valid := parseWire(opt)
							weight := VoteWeight(url, o.str(2))
							if !valid || weight == "" || o.uints[1] == 0 {
								complete = false
								continue
							}
							options = append(options, map[string]any{"option": o.uints[1], "weight": weight})
						}
						if len(options) == 0 {
							complete = false
						}
						data["options"] = options
					} else {
						data["option"] = fields.uints[3]
					}
					p.Body, _ = json.Marshal(data)
				} else {
					complete = false
				}
			}
			if len(p.Sender) > 256 || len(p.ContractAddress) > 256 {
				complete = false
				continue
			}
			paths = append(paths, p)
			if len(children) > 0 {
				walk(children, indices, append(append([]string{}, grants...), p.Sender))
			}
		}
	}
	walk(body.bytes[1], nil, []string{})
	return paths, complete
}

// VoteWeight converts legacy SDK decimal integers to the same units as v1.
func VoteWeight(url, weight string) string {
	if url != "/cosmos.gov.v1beta1.MsgVoteWeighted" {
		return weight
	}
	if weight == "" || len(weight) > 19 || strings.Trim(weight, "0123456789") != "" {
		return ""
	}
	s := strings.Repeat("0", 19-len(weight)) + weight
	return s[:1] + "." + s[1:]
}
