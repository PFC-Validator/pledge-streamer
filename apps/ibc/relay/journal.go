package relay

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
)

// One file under the existing exclusive signer lock. The first frame is a
// complete checkpoint. Subsequent frames contain one durable transition each.
// A non-JSON prefix makes older workers refuse the file instead of signing
// against a stale checkpoint.
const journalMagic = "IBC-RELAY-1\n"
const maxTail = 16 << 20

type change struct {
	packetsDirty bool
	Added        []Job                `json:"added,omitempty"`
	Removed      []string             `json:"removed,omitempty"`
	Coverage     map[string]*coverage `json:"coverage,omitempty"`
	ID           string               `json:"id,omitempty"`
	Attempt      *tx.Result           `json:"attempt,omitempty"`
	Outcome      *outcome             `json:"outcome,omitempty"`
}

func (c change) queueChanged() bool {
	return len(c.Added)+len(c.Removed) > 0 || c.Coverage != nil
}

func (c change) replay(l *ledger) bool {
	for _, j := range c.Added {
		l.Queue[j.id()] = j
	}
	for _, id := range c.Removed {
		delete(l.Queue, id)
	}
	if c.Coverage != nil {
		l.Coverage = c.Coverage
	}
	switch {
	case c.Attempt != nil:
		if c.ID == "" || c.Attempt.TimeoutHeight == 0 || c.Outcome != nil {
			return false
		}
		_, spent := l.Attempts[c.ID]
		if (l.Pending != "" || spent) && l.Pending != c.ID {
			return false
		}
		l.Attempts[c.ID] = *c.Attempt
		l.Pending = c.ID
	case c.Outcome != nil:
		if c.ID == "" || l.Pending != c.ID {
			return false
		}
		l.Outcomes[c.ID] = *c.Outcome
		l.Pending = ""
	default:
		if c.ID != "" {
			return false
		}
	}
	return true
}

// Chain the checksum through the checkpoint and each record so missing or
// reordered interior frames fail closed. Never discard a damaged final frame:
// it could be a reservation for a transaction already sent.
func frame(previous uint32, value any) ([]byte, uint32, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, 0, err
	}
	sum := crc32.Update(previous, crc32.IEEETable, data)
	buf := make([]byte, 8, 8+len(data))
	binary.LittleEndian.PutUint32(buf, uint32(len(data)))
	binary.LittleEndian.PutUint32(buf[4:], sum)
	return append(buf, data...), sum, nil
}

func (l *ledger) restore(b []byte) bool {
	if !bytes.HasPrefix(b, []byte(journalMagic)) {
		// An existing JSON ledger is migrated atomically on its first change.
		return json.Unmarshal(b, l) == nil
	}
	// The committed length also detects loss of a whole trailing record.
	if len(b) < len(journalMagic)+8 || binary.LittleEndian.Uint64(b[len(journalMagic):]) != uint64(len(b)) {
		return false
	}
	l.size = int64(len(b))
	b = b[len(journalMagic)+8:]
	first := true
	for len(b) > 0 {
		if len(b) < 8 {
			return false
		}
		n := int(binary.LittleEndian.Uint32(b))
		if n <= 0 || n > len(b)-8 {
			return false
		}
		data := b[8 : 8+n]
		l.checksum = crc32.Update(l.checksum, crc32.IEEETable, data)
		if l.checksum != binary.LittleEndian.Uint32(b[4:]) {
			return false
		}
		b = b[8+n:]
		if first {
			if json.Unmarshal(data, l) != nil || l.Queue == nil || l.Attempts == nil || l.Outcomes == nil {
				return false
			}
			l.tail = len(b)
			first = false
		} else {
			var c change
			if json.Unmarshal(data, &c) != nil || !c.replay(l) {
				return false
			}
		}
	}
	return !first
}

// The sole writer updates the end offset and record on the same file,
// then syncs both before returning. Any torn pair blocks reopening.
func writeSynced(f *os.File, offset int64, b []byte) error {
	_, err := f.WriteAt(b, offset)
	if err == nil {
		var end [8]byte
		binary.LittleEndian.PutUint64(end[:], uint64(offset)+uint64(len(b)))
		_, err = f.WriteAt(end[:], int64(len(journalMagic)))
	}
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// Write the complete current state on initialization, migration or compaction.
// Rename only after fsync, then sync the directory before acknowledging.
func (l *ledger) save() (err error) {
	defer func() {
		if err != nil {
			l.failed = true
		}
	}()
	buf, sum, err := frame(0, l)
	if err != nil {
		return err
	}
	dir := filepath.Dir(l.file)
	f, err := os.CreateTemp(dir, ".ibc-reserve-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.WriteString(journalMagic); err != nil {
		f.Close()
		return err
	}
	if err = writeSynced(f, int64(len(journalMagic)+8), buf); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), l.file); err != nil {
		return err
	}
	if err = syncDir(dir); err != nil {
		return err
	}
	l.size, l.tail, l.checksum = int64(len(journalMagic)+8+len(buf)), 0, sum
	return nil
}

func (l *ledger) appendChange(c change) error {
	if l.size == 0 || l.tail >= maxTail {
		return l.save()
	}
	buf, sum, err := frame(l.checksum, c)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(l.file, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil || st.Size() != l.size {
		f.Close()
		return errors.New("relay journal changed under signer lock")
	}
	if err = writeSynced(f, l.size, buf); err != nil {
		return err
	}
	l.checksum = sum
	l.size += int64(len(buf))
	l.tail += len(buf)
	return nil
}

func (l *ledger) persist(c change) error {
	if l.failed {
		return errors.New("journal persistence failed")
	}
	if !c.queueChanged() && c.Attempt == nil && c.Outcome == nil {
		return nil
	}
	if err := l.appendChange(c); err != nil {
		l.failed = true
		return err
	}
	if c.queueChanged() {
		l.publishMetrics()
	}
	if c.packetsDirty {
		l.publishPackets()
	}
	return nil
}

func (l *ledger) remove(c *change, id string) {
	if j, ok := l.Queue[id]; ok {
		if j.Kind == "timeout" {
			c.packetsDirty = true
		}
		l.index.remove(id, j)
		delete(l.Queue, id)
		c.Removed = append(c.Removed, id)
	}
}
