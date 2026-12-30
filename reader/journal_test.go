package reader

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/archive"
)

type journalSink struct {
	lane      archive.Lane
	confirmed bool
	records   []archive.StateRecord
}

func (s *journalSink) Lane() archive.Lane { return s.lane }
func (s *journalSink) CaptureState(_ context.Context, _ int64, _, _ []byte, _ string, writes []archive.StateRecord) error {
	s.records = writes
	return nil
}
func (s *journalSink) HasCapture(_ context.Context, _ int64, _, _ []byte, _ string, _ json.RawMessage) (bool, error) {
	return s.confirmed, nil
}

func journalLane() archive.Lane {
	return archive.Lane{Slug: "fork-a", ChainID: "shared-1", Incarnation: 2, AnchorHeight: 7, AnchorHash: strings.Repeat("AB", 32)}
}

func TestJournalHandoff(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	lane := journalLane()
	j, err := OpenJournal(home, lane, 8, []string{"wasm", "bank"})
	if err != nil {
		t.Fatal(err)
	}
	hash, root := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	key, val := []byte("a"), []byte("new")
	writes := []archive.StateRecord{
		{Store: "bank", Key: key, Value: []byte("old")},
		{Store: "wasm", Key: key, Delete: true},
		{Store: "bank", Key: key, Value: val},
		{Store: "bank", Key: []byte("b"), Value: []byte{}},
	}
	j.Finalize(7, hash, root)
	if b, err := j.Commit(0, nil); err != nil || b != nil {
		t.Fatal("replay published")
	}
	j.Finalize(8, hash, root)
	b, err := j.Commit(len(writes), func(i int) archive.StateRecord { return writes[i] })
	if err != nil || b != j.Latest() {
		t.Fatal(b, err)
	}
	key[0], val[0], hash[0], root[0] = 0, 0, 0, 0
	if len(b.Changes) != 3 || string(b.Changes[0].Key) != "a" || string(b.Changes[0].Value) != "new" || !b.Changes[1].Delete || b.Changes[2].Value == nil || b.Hash[0] != 1 || b.Root[0] != 2 {
		t.Fatalf("bad snapshot %+v", b)
	}
	j.Finalize(9, b.Hash, b.Root)
	if _, err = j.Commit(0, nil); err != nil {
		t.Fatal(err)
	}
	j.Close()
	resumed, err := OpenJournal(home, lane, 8, []string{"bank", "wasm"})
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if resumed.Profile() != j.Profile() {
		t.Fatal("profile changed on restart")
	}
	path := filepath.Join(home, "reader", strings.ToLower(lane.AnchorHash), j.Profile(), "00000000000000000008.json")
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	sink := &journalSink{lane: lane}
	identify := func(int64) ([]byte, []byte, error) { return b.Hash, b.Root, nil }
	sink.lane.Slug = "fork-b"
	if _, err := resumed.Drain(ctx, sink, 9, identify, true); err == nil {
		t.Fatal("accepted another fork")
	}
	sink.lane = lane
	sink.lane.AnchorHeight = 1
	sink.lane.AnchorHash = strings.Repeat("cd", 32)
	bad := func(int64) ([]byte, []byte, error) { return b.Hash, root, nil }
	if _, err := resumed.Drain(ctx, sink, 9, bad, false); err == nil {
		t.Fatal("accepted wrong root")
	}
	for range 2 {
		pending, err := resumed.Drain(ctx, sink, 8, identify, true)
		if err != nil || pending == nil || pending.Height != 8 || pending.Profile != j.Profile() {
			t.Fatal(pending, err)
		}
	}
	sink.confirmed = true
	if pending, err := resumed.Drain(ctx, sink, 8, identify, true); err != nil || pending != nil {
		t.Fatal(pending, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("acknowledged file retained")
	}
	if _, err := resumed.Drain(ctx, sink, 9, identify, false); err != nil || sink.records == nil || len(sink.records) != 0 {
		t.Fatal("empty commit lost", err)
	}
}

func TestJournalLimits(t *testing.T) {
	lane := journalLane()
	if _, err := OpenJournal(t.TempDir(), lane, 1, []string{"x", "x"}); err == nil {
		t.Fatal("duplicate store")
	}
	off, err := OpenJournal("", lane, 1, nil)
	if err != nil || off.Profile() != "" || off.queue != nil {
		t.Fatal("disabled journal started")
	}
	off.Close()
	j := &Journal{queue: make(chan Batch, 1)}
	hash := make([]byte, 32)
	if _, err := j.Commit(0, nil); err == nil {
		t.Fatal("missing identity")
	}
	j.Finalize(1, hash, hash)
	if _, err := j.Commit(100001, nil); err == nil {
		t.Fatal("unbounded writes")
	}
	j.Finalize(1, hash, hash)
	if _, err := j.Commit(1, func(int) archive.StateRecord {
		return archive.StateRecord{Store: "bank", Key: hash, Value: make([]byte, 8<<20)}
	}); err == nil {
		t.Fatal("unbounded bytes")
	}
	j.Finalize(1, hash, hash)
	if _, err := j.Commit(0, nil); err != nil {
		t.Fatal(err)
	}
	j.Finalize(2, hash, hash)
	if _, err := j.Commit(0, nil); err == nil || j.Latest().Height != 1 {
		t.Fatal("queue overflow published")
	}
}
