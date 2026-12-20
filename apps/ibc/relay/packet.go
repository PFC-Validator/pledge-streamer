package relay

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/proof"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	abci "github.com/cometbft/cometbft/abci/types"
	rpc "github.com/cometbft/cometbft/rpc/client"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	client "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	conn "github.com/cosmos/ibc-go/v8/modules/core/03-connection/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

// Source is the read-only subset shared between Streamer workers.
type Source interface {
	light.RPC
	BlockResults(context.Context, *int64) (*ctypes.ResultBlockResults, error)
}

type Job struct {
	Kind string
	Hint ibc.Event
}

func (j Job) id() string {
	e := j.Hint
	return fmt.Sprintf("%s/%s/%s/%s/%s/%s", j.Kind, e.Src.Chain, e.Src.Channel, e.Dst.Chain, e.Dst.Channel, e.Sequence)
}

// An observation is only a hint. Recover the exact bytes from committed results.
// Never reconstruct a commitment from re-serialized JSON or a decoded ICS-20 struct.
func extract(block *ctypes.ResultBlockResults, hint ibc.Event) (channel.Packet, []byte, error) {
	var p channel.Packet
	var ack []byte
	if block == nil || block.Height != hint.Height || hint.Height < 1 {
		return p, nil, errors.New("wrong event block")
	}
	found := false
	scan := func(events []abci.Event) error {
		for _, e := range events {
			if e.Type != hint.Kind {
				continue
			}
			a := map[string]string{}
			duplicate := false
			for _, attr := range e.Attributes {
				if _, ok := a[attr.Key]; ok {
					duplicate = true
				}
				a[attr.Key] = attr.Value
			}
			if a["packet_sequence"] != hint.Sequence || a["packet_src_port"] != "transfer" || a["packet_dst_port"] != "transfer" || a["packet_src_channel"] != hint.Src.Channel || a["packet_dst_channel"] != hint.Dst.Channel {
				continue
			}
			if duplicate || found {
				return errors.New("ambiguous packet")
			}
			seq, err := strconv.ParseUint(hint.Sequence, 10, 64)
			if err != nil || strconv.FormatUint(seq, 10) != hint.Sequence {
				return errors.New("bad sequence")
			}
			height, err := client.ParseHeight(a["packet_timeout_height"])
			if err != nil {
				return errors.New("bad timeout height")
			}
			ts, err := strconv.ParseUint(a["packet_timeout_timestamp"], 10, 64)
			if err != nil {
				return errors.New("bad timeout timestamp")
			}
			raw := func(key string) ([]byte, error) {
				encoded, ok := a[key+"_hex"]
				if !ok && len(a[key]) > 0 && len(a[key]) <= 65536 {
					return []byte(a[key]), nil
				}
				if len(encoded) == 0 || len(encoded) > 131072 {
					return nil, errors.New("missing or oversized packet attribute")
				}
				return hex.DecodeString(encoded)
			}
			data, err := raw("packet_data")
			if err != nil {
				return err
			}
			p = channel.NewPacket(data, seq, "transfer", hint.Src.Channel, "transfer", hint.Dst.Channel, height, ts)
			if err = p.ValidateBasic(); err != nil {
				return err
			}
			if hint.Kind == ibc.WriteAck {
				ack, err = raw("packet_ack")
				if err != nil {
					return err
				}
			}
			found = true
		}
		return nil
	}
	for _, t := range block.TxsResults {
		if t != nil && t.Code == 0 {
			if err := scan(t.Events); err != nil {
				return p, nil, err
			}
		}
	}
	if err := scan(block.FinalizeBlockEvents); err != nil {
		return p, nil, err
	}
	if !found {
		return p, nil, errors.New("packet event unavailable")
	}
	return p, ack, nil
}

func read(ctx context.Context, node proof.Querier, key []byte, h int64) ([]byte, error) {
	r, err := node.ABCIQueryWithOptions(ctx, "/store/ibc/key", key, rpc.ABCIQueryOptions{Height: h})
	if err != nil {
		return nil, err
	}
	if r == nil || r.Response.Code != 0 || r.Response.Log != "" || r.Response.Height != h || !bytes.Equal(r.Response.Key, key) {
		return nil, errors.New("IBC store key or height mismatch")
	}
	return r.Response.Value, nil
}

func checkPath(ctx context.Context, node proof.Querier, here, there ibc.End, h int64) (*conn.ConnectionEnd, error) {
	b, err := read(ctx, node, host.ChannelKey("transfer", here.Channel), h)
	if err != nil {
		return nil, err
	}
	var ch channel.Channel
	if ch.Unmarshal(b) != nil || ch.State != channel.OPEN || ch.Ordering != channel.UNORDERED || ch.Counterparty.PortId != "transfer" || ch.Counterparty.ChannelId != there.Channel || len(ch.ConnectionHops) != 1 || ch.Version != "ics20-1" {
		return nil, fmt.Errorf("not an open unordered ICS20 channel: %s %s", here.Chain, here.Channel)
	}
	b, err = read(ctx, node, host.ConnectionKey(ch.ConnectionHops[0]), h)
	if err != nil {
		return nil, err
	}
	var c conn.ConnectionEnd
	if c.Unmarshal(b) != nil || c.State != conn.OPEN || c.DelayPeriod != 0 || !bytes.Equal(c.Counterparty.Prefix.KeyPrefix, []byte("ibc")) {
		return nil, errors.New("unsupported or inactive IBC connection")
	}
	return &c, nil
}

func expired(p channel.Packet, h client.Height, t time.Time) bool {
	return !p.TimeoutHeight.IsZero() && h.GTE(p.TimeoutHeight) || p.TimeoutTimestamp != 0 && t.UnixNano() > 0 && uint64(t.UnixNano()) >= p.TimeoutTimestamp
}

var ErrDone = errors.New("packet already processed or ineligible")
var ErrWait = errors.New("waiting for next header or timeout")

func head(ctx context.Context, n Source, chain string) (client.Height, time.Time, error) {
	c, err := n.Commit(ctx, nil)
	if err != nil {
		return client.Height{}, time.Time{}, err
	}
	if c == nil || c.Header == nil || c.ChainID != chain || c.Height < 2 || time.Since(c.Time) > time.Minute || time.Until(c.Time) > 10*time.Second {
		return client.Height{}, time.Time{}, errors.New("stale or wrong chain head")
	}
	return client.NewHeight(client.ParseChainID(chain), uint64(c.Height)), c.Time, nil
}

// Prepare builds a single atomic transaction for the local target. Peers supply
// hints and proofs only. The local IBC client is the trust anchor.
func Prepare(ctx context.Context, local, peer Source, here, there ibc.End, job Job, signer string) ([]sdk.Msg, error) {
	return (*ledger)(nil).prepare(ctx, local, peer, here, there, job, signer)
}

// A nil ledger is the usual unsigned/API path.
func (l *ledger) prepare(ctx context.Context, local, peer Source, here, there ibc.End, job Job, signer string) ([]sdk.Msg, error) {
	return l.prepareBlock(ctx, local, peer, here, there, []Job{job}, signer)
}

// Reuse the two committed heads, event block and verified update chain.
// Every packet still needs its own local state check and membership proof.
func (l *ledger) prepareBlock(ctx context.Context, local, peer Source, here, there ibc.End, group []Job, signer string) ([]sdk.Msg, error) {
	if len(group) == 0 || len(group) > tx.MaxBatch {
		return nil, errors.New("invalid block size")
	}
	seen := make(map[string]bool, len(group))
	for _, j := range group {
		if !matches(j, here, there) || j.Hint.Height != group[0].Hint.Height || seen[j.id()] || (len(group) > 1 && j.Kind == "timeout") {
			return nil, errors.New("incompatible block jobs")
		}
		seen[j.id()] = true
	}
	dst, now, err := head(ctx, local, here.Chain)
	if err != nil {
		return nil, err
	}
	h := int64(dst.RevisionHeight)
	var block *ctypes.ResultBlockResults
	var src client.Height
	var stamp, verified time.Time
	var root []byte
	var msgs []sdk.Msg
	for i, job := range group {
		e := job.Hint
		// A restored observation can predate the peer's in-memory headers.
		// Check terminal local state before requesting historical packet data.
		seq, err := strconv.ParseUint(e.Sequence, 10, 64)
		if err != nil || seq == 0 || strconv.FormatUint(seq, 10) != e.Sequence {
			return nil, errors.New("bad sequence")
		}
		// A new send can reach the observer before the local store view
		// includes it. Absence at an earlier height is not settlement.
		if job.Kind == "timeout" && dst.RevisionHeight < uint64(e.Height) {
			return nil, ErrWait
		}
		var value []byte

		if job.Kind == "recv" {
			receipt, err := read(ctx, local, host.PacketReceiptKey("transfer", here.Channel, seq), h)
			if err != nil {
				return nil, err
			}
			if len(receipt) > 0 {
				return nil, ErrDone
			}
		} else {
			value, err = read(ctx, local, host.PacketCommitmentKey("transfer", here.Channel, seq), h)
			if err != nil {
				return nil, err
			}
			if len(value) == 0 {
				return nil, ErrDone
			}
		}
		if i == 0 {
			src, stamp, err = head(ctx, peer, there.Chain)
		}
		if err != nil {
			return nil, err
		}
		var p channel.Packet
		var ack []byte
		if job.Kind == "timeout" && l != nil {
			p, err = l.loadPacket(job)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
		if p.Sequence == 0 {
			// Legacy journals and newly queued sends can still use block results
			// while the background writer catches up. ACKs always use peer data.
			from := peer
			if job.Kind == "timeout" {
				from = local
			} else if src.RevisionHeight <= uint64(e.Height) {
				return nil, ErrWait
			}
			if block == nil {
				block, err = from.BlockResults(ctx, &e.Height)
			}
			if err != nil {
				return nil, err
			}
			p, ack, err = extract(block, e)
			if err != nil {
				return nil, err
			}
		}
		if job.Kind == "recv" {
			if expired(p, dst, now) {
				return nil, ErrDone
			}
		} else {
			if !bytes.Equal(value, channel.CommitPacket(nil, p)) {
				return nil, errors.New("local send commitment mismatch")
			}
			if job.Kind == "timeout" && !expired(p, src, stamp) {
				return nil, ErrWait
			}
		}
		if i == 0 {
			c, err := checkPath(ctx, local, here, there, h)
			if err != nil {
				return nil, err
			}
			other, err := checkPath(ctx, peer, there, here, int64(src.RevisionHeight)-1)
			if err != nil {
				return nil, err
			}
			if c.ClientId != other.Counterparty.ClientId || c.Counterparty.ClientId != other.ClientId {
				return nil, errors.New("mismatched client pair")
			}
			msgs, root, verified, err = light.UpdateWithTime(ctx, peer, local, there.Chain, here.Chain, c.ClientId, src, signer)
			if err != nil {
				return nil, fmt.Errorf("client: %w", err)
			}

			if len(msgs)+len(group) > 32 {
				return nil, errors.New("block exceeds message limit")
			}
		}
		if job.Kind == "timeout" && !expired(p, src, verified) {
			return nil, ErrWait
		}
		msg, err := proof.Build(ctx, peer, job.Kind, p, ack, src, root, signer)
		if err != nil {
			return nil, fmt.Errorf("packet proof: %w", err)
		}
		msgs = append(msgs, msg)
	}
	return msgs, nil
}

func matches(j Job, local, peer ibc.End) bool {
	e := j.Hint
	if e.Height < 1 {
		return false
	}
	switch j.Kind {
	case "recv":
		return e.Kind == ibc.Send && e.Src == peer && e.Dst == local
	case "ack":
		return e.Kind == ibc.WriteAck && e.Src == local && e.Dst == peer
	case "timeout":
		return e.Kind == ibc.Send && e.Src == local && e.Dst == peer
	}
	return false
}
