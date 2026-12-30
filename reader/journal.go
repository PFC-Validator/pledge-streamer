package reader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/archivefeed"
)

// Batch retains the on-disk format used by existing embedded hosts.
// A non-nil empty Changes slice means a committed block with no writes.
type Batch struct {
	Height     int64
	Hash, Root []byte
	Changes    []archive.StateRecord
}

// Journal collects optional SDK writes. Finalize and Commit run serially
// on the node. Only the background writer touches the filesystem.
type Journal struct {
	lane         archive.Lane
	from         int64
	dir, profile string
	pending      Batch
	latest       atomic.Pointer[Batch]
	queue        chan Batch
	wg           sync.WaitGroup
	drain        sync.Mutex
}

// OpenJournal preserves the checkpoint directory and order-independent store
// profile across restarts. An empty selection installs no listener or worker.
func OpenJournal(home string, lane archive.Lane, from int64, stores []string) (*Journal, error) {
	j := &Journal{lane: lane, from: from}
	if len(stores) == 0 {
		return j, nil
	}
	hash, err := hex.DecodeString(lane.AnchorHash)
	if err != nil || len(hash) != 32 || !slug.MatchString(lane.Slug) || lane.ChainID == "" || lane.Incarnation < 1 || lane.AnchorHeight < 1 || from < 1 || home == "" {
		return nil, errors.New("invalid capture identity")
	}
	names := slices.Clone(stores)
	slices.Sort(names)
	for i, name := range names {
		if name == "" || strings.ContainsRune(name, 0) || i > 0 && name == names[i-1] {
			return nil, fmt.Errorf("invalid or duplicate store %q", name)
		}
	}
	j.profile = fmt.Sprintf("v1-%x", sha256.Sum256([]byte(strings.Join(names, "\x00"))))
	j.dir = filepath.Join(home, "reader", hex.EncodeToString(hash), j.profile)
	if err := os.MkdirAll(j.dir, 0700); err != nil {
		return nil, err
	}
	j.queue = make(chan Batch, 8)
	j.wg.Go(func() {
		for b := range j.queue {
			if err := j.stage(b); err != nil {
				log.Printf("state gap at %d: %v", b.Height, err)
			}
		}
	})
	return j, nil
}

// Close drains accepted writes after the host has stopped delivering events.
func (j *Journal) Close() {
	if j.queue != nil {
		close(j.queue)
		j.wg.Wait()
	}
}
func (j *Journal) Lane() archive.Lane { return j.lane }
func (j *Journal) Profile() string    { return j.profile }

// Latest is immutable. Consumers must match the block hash and application root.
func (j *Journal) Latest() *Batch { return j.latest.Load() }

func (j *Journal) Finalize(height int64, hash, root []byte) {
	j.pending = Batch{Height: height, Hash: bytes.Clone(hash), Root: bytes.Clone(root)}
}

// Commit consumes exactly one finalize event. Read is indexed so an adapter
// need not allocate or copy a second SDK-sized slice before enforcing limits.
func (j *Journal) Commit(count int, read func(int) archive.StateRecord) (*Batch, error) {
	b := j.pending
	j.pending = Batch{}
	if j.queue == nil || b.Height < 1 || len(b.Hash) != 32 || len(b.Root) != 32 {
		return nil, errors.New("state gap, missing finalized identity")
	}
	if b.Height < j.from {
		return nil, nil
	}
	if count < 0 || count > 100000 {
		return nil, errors.New("state gap, invalid write count")
	}
	b.Changes = make([]archive.StateRecord, 0, count)
	type id struct{ store, key string }
	seen := make(map[id]int)
	budget := 8 << 20
	for i := 0; i < count; i++ {
		w := read(i)
		budget -= len(w.Store) + len(w.Key) + len(w.Value) + 64
		if budget < 0 || w.Store == "" || len(w.Key) == 0 || w.Delete && len(w.Value) != 0 {
			return nil, errors.New("state gap, invalid write or capture exceeded 8 MiB")
		}
		key := id{w.Store, string(w.Key)}
		pos, found := seen[key]
		if !found {
			pos = len(b.Changes)
			seen[key] = pos
			b.Changes = append(b.Changes, archive.StateRecord{})
		}
		w.Key, w.Value = bytes.Clone(w.Key), bytes.Clone(w.Value)
		b.Changes[pos] = w
	}
	select {
	case j.queue <- b:
		j.latest.Store(&b)
		return &b, nil
	default:
		return nil, errors.New("state gap, full capture queue")
	}
}

func fileName(h int64) string { return fmt.Sprintf("%020d.json", h) }

func (j *Journal) stage(b Batch) error {
	files, err := os.ReadDir(j.dir)
	if err != nil {
		return err
	}
	if len(files) >= 4096 {
		return errors.New("journal full")
	}
	f, err := os.CreateTemp(j.dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(b); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(j.dir, fileName(b.Height))); err != nil {
		return err
	}
	dir, err := os.Open(j.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// RetainedIdentity reads local committed metadata independently of the journal.
type RetainedIdentity func(height int64) (blockHash, appHash []byte, err error)

type CaptureArchive interface {
	Lane() archive.Lane
	CaptureState(context.Context, int64, []byte, []byte, string, []archive.StateRecord) error
	HasCapture(context.Context, int64, []byte, []byte, string, json.RawMessage) (bool, error)
}

// Drain serves both archive modes. With a separate writer it returns the
// first unacknowledged batch. Only a matching database row releases the file.
func (j *Journal) Drain(ctx context.Context, a CaptureArchive, tip int64, identity RetainedIdentity, external bool) (*archivefeed.Capture, error) {
	if j.dir == "" {
		return nil, nil
	}
	if !j.Matches(a.Lane()) {
		return nil, errors.New("capture archive lane mismatch")
	}
	j.drain.Lock()
	defer j.drain.Unlock()
	entries, err := os.ReadDir(j.dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		path := filepath.Join(j.dir, e.Name())
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		var b Batch
		if err = json.Unmarshal(raw, &b); err != nil {
			return nil, err
		}
		if b.Height < 1 || e.Name() != fileName(b.Height) || b.Changes == nil || len(b.Hash) != 32 || len(b.Root) != 32 {
			return nil, errors.New("invalid capture identity")
		}
		if b.Height > tip {
			break
		}
		hash, root, err := identity(b.Height)
		if err != nil || !bytes.Equal(hash, b.Hash) || !bytes.Equal(root, b.Root) {
			return nil, fmt.Errorf("unverifiable journal identity at %d", b.Height)
		}
		if external {
			data, err := json.Marshal(b.Changes)
			if err != nil {
				return nil, err
			}
			ok, err := a.HasCapture(ctx, b.Height, b.Hash, b.Root, j.profile, data)
			if err != nil {
				return nil, err
			}
			if !ok {
				if len(data) > archivefeed.MaxCapture-1024 {
					return nil, errors.New("capture exceeds export limit")
				}
				return &archivefeed.Capture{Height: b.Height, Hash: b.Hash, Root: b.Root, Profile: j.profile, Changes: data}, nil
			}
		} else if err := a.CaptureState(ctx, b.Height, b.Hash, b.Root, j.profile, b.Changes); err != nil {
			return nil, err
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// Matches checks the logical network independently of a local restart pin.
// A different anchor height requires a continuity check by the host before
// attachment. Every drained record still has to match the archived block.
func (j *Journal) Matches(lane archive.Lane) bool {
	l := j.lane
	return l.Slug == lane.Slug && l.ChainID == lane.ChainID && l.Incarnation == lane.Incarnation &&
		(l.AnchorHeight != lane.AnchorHeight || strings.EqualFold(l.AnchorHash, lane.AnchorHash))
}
