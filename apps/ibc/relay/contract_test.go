package relay

import (
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"github.com/stretchr/testify/require"
)

func TestPrepareContractPackets(t *testing.T) {
	contract := ibc.End{Chain: "phoenix-1", Channel: "channel-26", Port: "wasm.terra1e0mrzy8077druuu42vs0hu7ugguade0cj65dgtauyaw4gsl4kv0qtdf2au"}
	transfer := ibc.End{Chain: "osmosis-1", Channel: "channel-341"}
	other := ibc.End{Chain: "osmosis-1", Channel: "channel-109629", Port: "wasm.osmo10vzkd8pyme67z38epdr3gf027y03dxq7t8vau5fp3r28vxks7mwse02j8f"}
	hub := ibc.End{Chain: "cosmoshub-4", Channel: "channel-1851", Port: "wasm.cosmos17kzlqt4e0ncuwvluzfpuxed7trqw8wzk42kwnh3r6fwdnlzx8p6q0w69js"}
	for _, r := range []ibc.Route{{A: contract, B: transfer}, {A: transfer, B: contract}, {A: other, B: hub}, {A: hub, B: other}} {
		for _, kind := range []string{"recv", "ack", "timeout"} {
			t.Run(r.A.Chain+"-"+r.B.Chain+"/"+kind, func(t *testing.T) {
				mode := ""
				if kind == "timeout" {
					mode = "pruned"
				}
				msgs, err := prepareCase(t, r.A, r.B, kind, mode)
				require.NoError(t, err)
				require.Len(t, msgs, 1)
				var p channel.Packet
				switch m := msgs[0].(type) {
				case *channel.MsgRecvPacket:
					p = m.Packet
					require.NotEmpty(t, m.ProofCommitment)
				case *channel.MsgAcknowledgement:
					p = m.Packet
					require.NotEmpty(t, m.ProofAcked)
					require.Equal(t, []byte{9, 0, 254}, m.Acknowledgement)
				case *channel.MsgTimeout:
					p = m.Packet
					require.NotEmpty(t, m.ProofUnreceived)
				default:
					t.Fatal("missing packet message")
				}
				require.Equal(t, r.A.PortID(), p.SourcePort)
				require.Equal(t, r.B.PortID(), p.DestinationPort)
				require.Equal(t, []byte{0, 255, 17}, p.Data)
			})
		}
	}
	for _, mode := range []string{"ordered", "wrong counterparty", "wrong version", "wrong root"} {
		msgs, err := prepareCase(t, contract, transfer, "recv", mode)
		require.Error(t, err, mode)
		require.Empty(t, msgs)
	}
}
