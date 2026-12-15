package txwire

import (
	"bytes"
	"encoding/json"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func field(n protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), value)
}
func packed(url string, data []byte) []byte {
	return append(field(1, []byte(url)), field(2, data)...)
}

func TestPathsBounds(t *testing.T) {
	leaf := packed("/fixture.Message", nil)
	raw := func(msg []byte) []byte { return field(1, field(1, msg)) }
	for _, malformed := range [][]byte{nil, {0xff}, raw(nil), raw(packed(execURL, nil)), raw(packed(execURL, []byte{0xff}))} {
		if _, ok := Paths(malformed); ok {
			t.Fatalf("malformed accepted %x", malformed)
		}
	}
	msg := leaf
	for i := 0; i < maxDepth; i++ {
		msg = packed(execURL, append(field(1, []byte("agent")), field(2, msg)...))
		paths, ok := Paths(raw(msg))
		if ok != (i < maxDepth-1) || len(paths) != min(i+2, maxDepth) {
			t.Fatalf("depth %d, complete %v, count %d", i+2, ok, len(paths))
		}
	}
	for _, n := range []int{maxMessages, maxMessages + 1} {
		paths, ok := Paths(field(1, bytes.Repeat(field(1, leaf), n)))
		if ok != (n == maxMessages) || len(paths) != maxMessages {
			t.Fatalf("count %d, complete %v, got %d", n, ok, len(paths))
		}
	}
}

func TestPathsWeightedVoteAndProposal(t *testing.T) {
	weight := append([]byte{8, 1}, field(2, []byte("500000000000000000"))...)
	vote := append([]byte{8, 42}, field(2, []byte("voter"))...)
	vote = append(vote, field(3, weight)...)
	child := packed("/cosmos.gov.v1beta1.MsgVoteWeighted", vote)
	proposal := packed("/cosmos.gov.v1.MsgSubmitProposal", field(1, child))
	paths, ok := Paths(field(1, append(field(1, proposal), field(1, child)...)))
	if !ok || len(paths) != 2 || paths[0].ProposalID != "" || paths[1].ProposalID != "42" || paths[1].Sender != "voter" {
		t.Fatalf("proposed action counted or vote missing: %+v", paths)
	}
	var body struct{ Options []struct{ Weight string } }
	if json.Unmarshal(paths[1].Body, &body) != nil || len(body.Options) != 1 || body.Options[0].Weight != "0.500000000000000000" {
		t.Fatalf("weight: %s", paths[1].Body)
	}
}
