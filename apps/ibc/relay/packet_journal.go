package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

// One immutable packet per open send. Keep packet data (including memos)
// out of the JSON rewritten and fsynced on every signer reservation.
const maxPacketRecord = 66 << 10 // 64 KiB data plus bounded ICS-20 envelope

func packetName(j Job) string {
	return fmt.Sprintf("%x.packet", sha256.Sum256([]byte(fmt.Sprintf("%s/%d", j.id(), j.Hint.Height))))
}

func (l *ledger) packetDir() string { return l.file + ".packets" }

// The worker loop is the only producer. Publish a copy of the durable queue,
// never its mutable maps. A slow disk or block source cannot block signing.
func (l *ledger) publishPackets() {
	if l.packets == nil {
		return
	}
	var sends []Job
	for _, j := range l.Queue {
		if j.Kind == "timeout" {
			sends = append(sends, j)
		}
	}
	select {
	case <-l.packets:
	default:
	}
	l.packets <- sends
}

func (l *ledger) startPackets(parent context.Context, local Source) func() {
	ctx, cancel := context.WithCancel(parent)
	l.packets = make(chan []Job, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		l.runPackets(ctx, local)
	}()
	l.publishPackets() // retry uncaptured sends after a crash or upgrade
	return func() {
		cancel()
		<-done // drain the writer before releasing the journal lock
		l.packets = nil
	}
}

func (l *ledger) runPackets(ctx context.Context, local Source) {
	retry := time.NewTicker(30 * time.Second)
	defer retry.Stop()
	var sends []Job
	for {
		select {
		case <-ctx.Done():
			return
		case sends = <-l.packets:
		case <-retry.C:
		}
		if err := reconcilePackets(ctx, l.packetDir(), local, sends); err != nil && ctx.Err() == nil {
			slog.Warn("timeout packet recovery gap", "error", err)
		}
	}
}

func checkPacketDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&0007 != 0 {
		return errors.New("timeout packet directory must be private")
	}
	// A persistent volume remount can restore group bits via fsGroup.
	if info.Mode().Perm()&0070 != 0 {
		return os.Chmod(dir, 0700)
	}
	return nil
}

// Only the journal writer changes this directory. Remove orphans left by
// interruption after a queue update, including partially written records.
func reconcilePackets(ctx context.Context, dir string, local Source, sends []Job) error {
	err := checkPacketDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		if len(sends) == 0 {
			return nil
		}
		if err := os.Mkdir(dir, 0700); err != nil {
			return err
		}
		if err := syncDir(filepath.Dir(dir)); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	missing := make(map[string]Job, len(sends))
	for _, j := range sends {
		missing[packetName(j)] = j
	}
	var first error
	for _, e := range entries {
		name := e.Name()
		if _, ok := missing[name]; ok {
			delete(missing, name)
			continue
		}
		stem, packet := strings.CutSuffix(name, ".packet")
		_, decodeErr := hex.DecodeString(stem)
		owned := packet && len(stem) == 2*sha256.Size && decodeErr == nil
		if !e.IsDir() && (owned || strings.HasPrefix(name, ".writing-")) {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && first == nil {
				first = err
			}
		}
	}
	for name, j := range missing {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := savePacket(attempt, filepath.Join(dir, name), local, j)
		cancel()
		if err != nil && first == nil {
			first = fmt.Errorf("%s at height %d: %w", j.id(), j.Hint.Height, err)
		}
	}
	return first
}

func savePacket(ctx context.Context, path string, local Source, j Job) error {
	e := j.Hint
	if j.Kind != "timeout" || e.Kind != ibc.Send || e.Height < 1 {
		return errors.New("invalid timeout hint")
	}
	b, err := local.BlockResults(ctx, &e.Height)
	if err != nil {
		return errors.New("send block unavailable")
	}
	p, _, err := extract(b, e)
	if err != nil {
		return err
	}
	h, _, err := head(ctx, local, e.Src.Chain)
	if err != nil {
		return err
	}
	if h.RevisionHeight < uint64(e.Height) {
		return ErrWait
	}
	value, err := read(ctx, local, host.PacketCommitmentKey(e.Src.PortID(), e.Src.Channel, p.Sequence), int64(h.RevisionHeight))
	if err != nil {
		return err
	}
	if !bytes.Equal(value, channel.CommitPacket(nil, p)) {
		return errors.New("send commitment unavailable or mismatched")
	}
	data, err := p.Marshal()
	if err != nil || len(data) > maxPacketRecord {
		return errors.New("cannot encode timeout packet")
	}
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".writing-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// The packet commitment alone doesn't bind the sequence, ports or channels.
// Check them separately, then Prepare checks the live commitment and proof.
func (l *ledger) loadPacket(j Job) (channel.Packet, error) {
	var p channel.Packet
	if err := checkPacketDir(l.packetDir()); err != nil {
		return p, err
	}
	f, err := os.Open(filepath.Join(l.packetDir(), packetName(j)))
	if err != nil {
		return p, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxPacketRecord+1))
	e := j.Hint
	if err != nil || len(raw) > maxPacketRecord || p.Unmarshal(raw) != nil ||
		len(p.Data) > 65536 || p.ValidateBasic() != nil ||
		strconv.FormatUint(p.Sequence, 10) != e.Sequence ||
		!e.Src.ValidPort() || !e.Dst.ValidPort() || p.SourcePort != e.Src.PortID() || p.DestinationPort != e.Dst.PortID() ||
		p.SourceChannel != e.Src.Channel || p.DestinationChannel != e.Dst.Channel {
		return channel.Packet{}, errors.New("invalid timeout packet record")
	}
	return p, nil
}
