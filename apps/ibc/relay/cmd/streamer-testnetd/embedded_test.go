package main

import (
	relay "github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"testing"
)

func TestNoPledgeFallback(t *testing.T) {
	cfg := relay.Config{Chain: p, Profile: "pledge-2-embedded"}
	if !validProfile(cfg) {
		t.Fatal("embedded disabled")
	}
	cfg.IBCOnly = &relay.IBCOnly{Providers: []string{"https://public.invalid"}}
	if validProfile(cfg) {
		t.Fatal("mixed mode")
	}
	cfg.Profile = ""
	if validProfile(cfg) {
		t.Fatal("light fallback")
	}
	cfg.Chain = o
	if !validProfile(cfg) {
		t.Fatal("Osmosis observer unavailable")
	}
}
