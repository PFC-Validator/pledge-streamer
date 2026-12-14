package relay

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"net"
	"strconv"
	"strings"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
	tm "github.com/cosmos/ibc-go/v8/modules/light-clients/07-tendermint"
)

func verifyPath(ctx context.Context, s checkedStore, here, there ibc.End, h int64) error {
	con, err := checkPath(ctx, s, here, there, h)
	if err != nil {
		return err
	}
	data, err := read(ctx, s, host.FullClientStateKey(con.ClientId), h)
	if err != nil {
		return err
	}
	var any codectypes.Any
	var cs tm.ClientState
	if any.Unmarshal(data) != nil || any.TypeUrl != "/ibc.lightclients.tendermint.v1.ClientState" || cs.Unmarshal(any.Value) != nil || cs.ChainId != there.Chain || !cs.FrozenHeight.IsZero() {
		return errors.New("wrong or frozen counterparty client")
	}
	return nil
}
func validatePeer(peer string) error {
	id, addr, _ := strings.Cut(peer, "@")
	b, e := hex.DecodeString(id)
	host, port, err := net.SplitHostPort(addr)
	p, perr := strconv.ParseUint(port, 10, 16)
	if e != nil || len(b) != 20 || id != strings.ToLower(id) || host == "" || err != nil || perr != nil || p == 0 {
		return errors.New("invalid block peer")
	}
	return nil
}

// The allocation counter is proof of access to the IBC store. It is not a
// channel reservation. Always take the final channel ID from the handshake.
func verifiedSequence(ctx context.Context, s checkedStore) (uint64, error) {
	b, e := read(ctx, s, []byte(channel.KeyNextChannelSequence), s.header.Height-1)
	if e != nil {
		return 0, e
	}
	if len(b) != 8 {
		return 0, errors.New("missing or malformed next channel sequence")
	}
	return binary.BigEndian.Uint64(b), nil
}
