package relay

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	"golang.org/x/sys/unix"
)

// Reserve before signing. A lost response or crash must never grant a second
// attempt at the same packet, or reset the operator's lifetime attempt budget.
type ledger struct {
	Coverage map[string]*coverage `json:"timeout_coverage,omitempty"`
	limits   map[string]int
	metrics  atomic.Value       // immutable Prometheus text for concurrent mesh scrapes
	Queue    map[string]Job     `json:"queue"`
	Outcomes map[string]outcome `json:"outcomes"`
	scanned  int64
	Chain    string               `json:"chain"`
	Account  string               `json:"account"`
	Attempts map[string]tx.Result `json:"attempts"`
	Pending  string               `json:"pending"`
	lock     *os.File
	file     string
	limit    int
	observed map[ibc.Event]bool
	packets  chan []Job
	failed   bool
}

func openLedger(path, chain, account string, limit int) (*ledger, error) {
	if !filepath.IsAbs(path) || limit < 1 || limit > 10000 {
		return nil, errors.New("live mode requires absolute journal path and max_attempts 1..10000")
	}
	f, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	v := &ledger{Queue: map[string]Job{}, Outcomes: map[string]outcome{}, Chain: chain, Account: account, Attempts: map[string]tx.Result{}, lock: f, file: path, limit: limit}
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		// A pre-existing nonempty lock file marks a previously initialized ledger.
		if st, e := f.Stat(); e != nil || st.Size() != 0 {
			f.Close()
			return nil, errors.New("journal missing after initialization")
		}
		if err = v.save(); err != nil {
			f.Close()
			return nil, err
		}
	} else if err != nil || json.Unmarshal(b, v) != nil || v.Chain != chain || v.Account != account || v.Attempts == nil || v.Queue == nil || v.Outcomes == nil || v.Pending != "" && v.Attempts[v.Pending].TimeoutHeight == 0 {
		f.Close()
		return nil, errors.New("journal is invalid or belongs to another signer")
	}
	if _, err = f.WriteAt([]byte("initialized"), 0); err != nil || f.Sync() != nil {
		f.Close()
		return nil, errors.New("cannot initialize journal lock")
	}
	return v, nil
}
func (l *ledger) save() (err error) {
	defer func() {
		if err != nil {
			l.failed = true
		}
	}()
	dir := filepath.Dir(l.file)
	f, err := os.CreateTemp(dir, ".ibc-reserve-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(l); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(f.Name(), l.file); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	l.publishMetrics()
	l.publishPackets()
	return nil
}
func (l *ledger) reserve(id string, r tx.Result) error {
	_, seen := l.Attempts[id]
	if l.failed || seen || l.Pending != "" || len(l.Attempts) >= l.limit || r.TimeoutHeight == 0 {
		return errors.New("attempt already reserved, pending, or over budget")
	}
	l.Attempts[id] = r
	l.Pending = id
	return l.save()
}
