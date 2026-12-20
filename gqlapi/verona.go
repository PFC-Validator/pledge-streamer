package gqlapi

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

var veronaModule = chainModule{
	cohorts:    cohortField,
	attributes: veronaKeys,
	extension:  `extend type Transaction { veronaEvents: String }`,
}

// Preserve event order and message indices, but avoid transferring signatures,
// raw authenticator credentials and packet memos for every dashboard refresh.
var veronaKeys = map[string]string{
	"tx":           "fee fee_payer acc_seq",
	"message":      "sender action msg_index",
	"execute":      "_contract_address",
	"use_feegrant": "granter grantee",
	"set_feegrant": "granter grantee",
	"abstractaccount.v1.EventAccountRegistered": "contract_addr creator code_id",
	"wasm-create_abstract_account":              "_contract_address contract_address authenticator",
}

const packetKeys = "packet_src_port packet_dst_port packet_src_channel packet_dst_channel packet_sequence packet_data_hex packet_data msg_index"

type veronaEvent struct {
	Type       string            `json:"type"`
	Attributes []veronaAttribute `json:"attributes"`
}
type veronaAttribute struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func (t Transaction) VeronaEvents(ctx context.Context) (*string, error) {
	if t.Result == nil {
		return nil, nil
	}
	var result struct {
		Events []veronaEvent `json:"events"`
	}
	if json.Unmarshal([]byte(*t.Result), &result) != nil || result.Events == nil {
		return nil, errors.New("missing transaction events")
	}
	out := make([]veronaEvent, 0)
	for _, e := range result.Events {
		keys := veronaKeys[e.Type]
		switch e.Type {
		case "send_packet", "recv_packet", "acknowledge_packet", "timeout_packet":
			keys = packetKeys
		}
		if keys == "" {
			continue
		}
		attrs := make([]veronaAttribute, 0, len(e.Attributes))
		for _, a := range e.Attributes {
			if a.Key == "" || strings.Contains(a.Key, " ") || !strings.Contains(" "+keys+" ", " "+a.Key+" ") {
				continue
			}
			switch a.Key {
			case "authenticator":
				var auth map[string]json.RawMessage
				if json.Unmarshal([]byte(a.Value), &auth) != nil || len(auth) != 1 {
					continue
				}
				for k := range auth {
					a = veronaAttribute{"authenticator_kind", k}
				}
			case "packet_data", "packet_data_hex":
				data := []byte(a.Value)
				if a.Key == "packet_data_hex" {
					var err error
					data, err = hex.DecodeString(a.Value)
					if err != nil {
						continue
					}
				}
				var packet struct{ Denom, Amount string }
				if json.Unmarshal(data, &packet) != nil {
					continue
				}
				attrs = append(attrs, veronaAttribute{"denom", packet.Denom}, veronaAttribute{"amount", packet.Amount})
				continue
			}
			attrs = append(attrs, a)
		}
		if len(attrs) > 0 {
			e.Attributes = attrs
			out = append(out, e)
		}
	}
	data, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	s := string(data)
	return textField(ctx, &s)
}
