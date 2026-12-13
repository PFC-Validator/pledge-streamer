package store

import (
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
)

type executionResult struct {
	Code   json.Number `json:"code"`
	Events []event     `json:"events"`
}

type event struct {
	Type       string      `json:"type"`
	Attributes []attribute `json:"attributes"`
}

type attribute struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type transfer struct {
	Sender, Recipient, Denom, Amount string
	EventIndex                       int
}

func project(tx Transaction, events []event) (map[string][]string, []transfer) {
	activity := make(map[string][]string)
	add := func(address, role string) {
		if address != "" && !slices.Contains(activity[address], role) {
			activity[address] = append(activity[address], role)
		}
	}
	for _, msg := range tx.Messages {
		add(msg.Sender, "sender")
		add(msg.ContractAddress, "contract")
	}
	var transfers []transfer
	for i, event := range events {
		switch {
		case event.Type == "transfer":
			sender, recipient := event.value("sender"), event.value("recipient")
			add(sender, "sender")
			add(recipient, "recipient")
			if tx.Code == 0 && sender != "" && recipient != "" {
				transfers = append(transfers, eventTransfers(event.value("amount"), sender, recipient, i)...)
			}
		case event.Type == "message":
			add(event.value("sender"), "sender")
		case event.Type == "coin_spent":
			add(event.value("spender"), "spender")
		case event.Type == "coin_received":
			add(event.value("receiver"), "recipient")
		case event.Type == "tx":
			add(event.value("fee_payer"), "fee_payer")
		case event.Type == "wasm", strings.HasPrefix(event.Type, "wasm-"),
			event.Type == "execute", event.Type == "instantiate", event.Type == "migrate":
			add(event.value("_contract_address"), "contract")
		}
	}
	for address := range activity {
		slices.Sort(activity[address])
	}
	return activity, transfers
}

// value accepts plain CometBFT attributes and legacy Tendermint base64 pairs.
// Multiple distinct values cannot be mapped to one unambiguous projection.
func (e event) value(key string) string {
	result := ""
	encoded := base64.StdEncoding.EncodeToString([]byte(key))
	for _, attr := range e.Attributes {
		var value string
		switch attr.Key {
		case key:
			value = attr.Value
		case encoded:
			data, err := base64.StdEncoding.DecodeString(attr.Value)
			if err != nil {
				continue
			}
			value = string(data)
		default:
			continue
		}
		if value == "" {
			continue
		}
		if result != "" && result != value {
			return ""
		}
		result = value
	}
	return result
}

func eventTransfers(coins, sender, recipient string, index int) []transfer {
	var transfers []transfer
	for coin := range strings.SplitSeq(coins, ",") {
		at := strings.IndexFunc(coin, func(r rune) bool { return r < '0' || r > '9' })
		if at < 1 {
			return nil
		}
		amount, denom := strings.TrimLeft(coin[:at], "0"), coin[at:]
		if amount == "" {
			continue
		}
		if len(amount) > 78 || strings.TrimSpace(denom) != denom {
			return nil
		}
		transfers = append(transfers, transfer{sender, recipient, denom, amount, index})
	}
	return transfers
}
