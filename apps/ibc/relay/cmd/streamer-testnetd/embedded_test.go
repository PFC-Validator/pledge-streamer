package main

import (
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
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

func TestProviderOsmoOnly(t *testing.T) {
	full := []relay.Config{{Chain: h, Profile: "provider-embedded"}, {Chain: o, Profile: "osmo-test-5-embedded"}, {Chain: p, Profile: "pledge-2-embedded"}}
	if !validConfigs(full) || validConfigs(full[:2]) {
		t.Fatal("default must require all three chains")
	}
	saved, original := networks[p], paths
	defer func() { networks[p], paths = saved, original }()
	providerOsmoOnly()
	if !validConfigs(full[:2]) || validConfigs(full) || validConfigs(full[1:]) || validConfigs([]relay.Config{full[0], full[0]}) {
		t.Fatal("incorrect pair membership")
	}
	if _, ok := networks[p]; ok || len(lanes(p)) != 0 || len(paths) != 1 || lanes(h)[0].b.chain != o || lanes(o)[0].b.chain != h {
		t.Fatal("inactive signer or maintenance lane")
	}
	if len(lanesFor(h, observationPaths)) != 2 || len(lanesFor(o, observationPaths)) != 2 {
		t.Fatal("lost embedded checkpoint routes")
	}

	wake := make(chan ibc.Event, 2)
	n := &node{}
	n.notify(ibc.Snapshot{Chain: h, Blocks: []ibc.Clock{{Height: 100}}, Events: []ibc.Event{
		{Height: 100, Kind: ibc.Send, Src: ibc.End{Chain: h}, Dst: ibc.End{Chain: p}},
		{Height: 100, Kind: ibc.Send, Src: ibc.End{Chain: h}, Dst: ibc.End{Chain: o}},
	}}, wake)
	if len(wake) != 1 || (<-wake).Dst.Chain != o {
		t.Fatal("expected only the active lane to wake the relay")
	}
}
