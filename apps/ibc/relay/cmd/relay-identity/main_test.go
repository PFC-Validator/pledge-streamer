package main

import (
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	"testing"
)

func TestRestartAndPin(t *testing.T) {
	dir := t.TempDir()
	c := relay.Config{Chain: "secret-4", Tx: &tx.Config{ChainID: "secret-4", GasPrice: "0.1uscrt", MaxFee: "500000uscrt", MaxGas: 5000000}}
	if err := configure(&c, dir); err != nil {
		t.Fatal(err)
	}
	address := c.Tx.Address
	if err := configure(&c, dir); err != nil || c.Tx.Address != address {
		t.Fatal("identity changed", err)
	}
	if configure(&c, t.TempDir()) == nil {
		t.Fatal("accepted replacement")
	}
	c.Tx.Broadcast = true
	if configure(&c, dir) == nil {
		t.Fatal("accepted broadcast")
	}
}
