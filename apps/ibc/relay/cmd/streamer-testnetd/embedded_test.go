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

func TestPerChainEmbeddedProfiles(t *testing.T) {
	for _, chain := range []string{o, h} {
		cfg := relay.Config{Chain: chain, Profile: chain + "-embedded"}
		if !validProfile(cfg) {
			t.Fatal(chain)
		}
		for _, bad := range []relay.Config{
			{Chain: chain, Profile: p + "-embedded"},
			{Chain: chain, Profile: cfg.Profile, IBCOnly: &relay.IBCOnly{Providers: []string{"https://public.invalid"}}},
			{Chain: chain, Profile: cfg.Profile, RPC: "http://localhost:26657"},
			{Chain: chain, Profile: cfg.Profile, Feed: "http://localhost"},
			{Chain: chain, Profile: cfg.Profile, Standby: true},
		} {
			if validProfile(bad) {
				t.Fatal("invalid profile", bad)
			}
		}
	}
}
