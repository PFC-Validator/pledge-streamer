// Package txwire decodes Cosmos transactions without linking a chain SDK.
package txwire

import (
	"encoding/json"
	"strconv"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
)

type Message struct {
	TypeURL, Sender, ContractAddress string
	Body                             json.RawMessage
}

type wireFields struct {
	bytes map[protowire.Number][][]byte
	uints map[protowire.Number]uint64
}

func parseWire(raw []byte) (wireFields, bool) {
	out := wireFields{bytes: make(map[protowire.Number][][]byte), uints: make(map[protowire.Number]uint64)}
	for len(raw) > 0 {
		number, kind, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return out, false
		}
		raw = raw[n:]
		size := protowire.ConsumeFieldValue(number, kind, raw)
		if size < 0 {
			return out, false
		}
		switch kind {
		case protowire.BytesType:
			value, _ := protowire.ConsumeBytes(raw)
			out.bytes[number] = append(out.bytes[number], value)
		case protowire.VarintType:
			out.uints[number], _ = protowire.ConsumeVarint(raw)
		}
		raw = raw[size:]
	}
	return out, true
}

func (f wireFields) last(n protowire.Number) []byte {
	values := f.bytes[n]
	if len(values) == 0 {
		return nil
	}
	return values[len(values)-1]
}

func (f wireFields) str(n protowire.Number) string {
	raw := f.last(n)
	if !utf8.Valid(raw) {
		return ""
	}
	for _, b := range raw {
		if b == 0 {
			return ""
		}
	}
	return string(raw)
}

// Unrecognized message types keep their type URL and the original TxRaw bytes
// remain the source for a chain-specific decoder.
func DecodeTx(raw []byte) (string, []Message) {
	envelope, ok := parseWire(raw)
	if !ok {
		return "", nil
	}
	body, ok := parseWire(envelope.last(1))
	if !ok {
		return "", nil
	}
	messages := make([]Message, len(body.bytes[1]))
	for i, encoded := range body.bytes[1] {
		anyMsg, ok := parseWire(encoded)
		if !ok {
			continue
		}
		typeURL := anyMsg.str(1)
		messages[i] = decodeMessage(typeURL, anyMsg.last(2))
	}
	return body.str(2), messages
}

func decodeMessage(typeURL string, raw []byte) Message {
	msg := Message{TypeURL: typeURL}
	fields, ok := parseWire(raw)
	if !ok || typeURL == "" {
		return msg
	}
	body := map[string]any{"@type": typeURL}
	switch typeURL {
	case "/cosmwasm.wasm.v1.MsgExecuteContract":
		msg.Sender, msg.ContractAddress = fields.str(1), fields.str(2)
		body["sender"], body["contract"], body["funds"] = msg.Sender, msg.ContractAddress, decodeCoins(fields.bytes[5])
		if payload := fields.last(3); json.Valid(payload) {
			body["msg"] = json.RawMessage(payload)
		}
	case "/cosmos.bank.v1beta1.MsgSend":
		msg.Sender = fields.str(1)
		body["from_address"], body["to_address"], body["amount"] = msg.Sender, fields.str(2), decodeCoins(fields.bytes[3])
	case "/cosmos.gov.v1.MsgVote", "/cosmos.gov.v1beta1.MsgVote":
		msg.Sender = fields.str(2)
		body["proposal_id"], body["voter"], body["option"] = strconv.FormatUint(fields.uints[1], 10), msg.Sender, fields.uints[3]
	}
	msg.Body, _ = json.Marshal(body)
	return msg
}

func decodeCoins(encoded [][]byte) []map[string]string {
	coins := make([]map[string]string, 0, len(encoded))
	for _, raw := range encoded {
		if f, ok := parseWire(raw); ok {
			coins = append(coins, map[string]string{"denom": f.str(1), "amount": f.str(2)})
		}
	}
	return coins
}
