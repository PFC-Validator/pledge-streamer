package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	abci "github.com/cometbft/cometbft/abci/types"
	core "github.com/cometbft/cometbft/rpc/core/types"
)

type RaceConfig struct {
	VerifyOnly bool   `json:"verify_only,omitempty"`
	Listen     string `json:"listen,omitempty"`
	File       string `json:"file"`
	Gas        uint64 `json:"gas"`
}

func (c RaceConfig) validMode(t *tx.Config) bool {
	if c.VerifyOnly {
		return t == nil && c.Gas == 0
	}
	return t != nil && !t.Broadcast && t.Signer == "" && c.Gas > 0 && c.Gas <= t.MaxGas
}

type RaceRow struct {
	FinishedMS int64 `json:"finished_ms,omitempty"`

	ID          string           `json:"id"`
	Kind        string           `json:"kind"`
	Source      ibc.End          `json:"source"`
	Destination ibc.End          `json:"destination"`
	Sequence    string           `json:"sequence"`
	HintHeight  int64            `json:"hint_height,omitempty"`
	DetectedMS  int64            `json:"detected_ms,omitempty"`
	ProofHeight int64            `json:"proof_height,omitempty"`
	ProofMS     int64            `json:"proof_seen_ms,omitempty"`
	ReadyMS     int64            `json:"simulation_ready_ms,omitempty"`
	TotalMS     int64            `json:"elapsed_ms,omitempty"`
	StagesUS    map[string]int64 `json:"stage_us,omitempty"`
	GasUsed     uint64           `json:"gas_used,omitempty"`
	Fee         string           `json:"simulated_fee,omitempty"`
	Updates     int              `json:"updates"`
	Status      string           `json:"status"`
	Error       string           `json:"error,omitempty"`
	Winner      raceWinner       `json:"winner"`
	Margin      *int64           `json:"ready_before_commit_ms,omitempty"`
}
type raceWinner struct {
	Height   int64  `json:"height,omitempty"`
	Index    *int   `json:"tx_index,omitempty"`
	Signer   string `json:"event_signer,omitempty"`
	CommitMS int64  `json:"estimated_commit_ms,omitempty"`
	Gap      string `json:"gap,omitempty"`
}

func (row *RaceRow) score() {
	row.Margin = nil
	if row.ReadyMS != 0 && row.Winner.CommitMS != 0 {
		margin := row.Winner.CommitMS - row.ReadyMS
		row.Margin = &margin
	}
}
func newRow(j Job) RaceRow {
	return RaceRow{ID: j.id(), Kind: j.Kind, Source: j.Hint.Src, Destination: j.Hint.Dst, Sequence: j.Hint.Sequence, Status: "unmeasured"}
}

type raceLog struct {
	mu       sync.Mutex
	file     string
	chain    string
	rows     map[string]RaceRow
	heads    map[string]int64
	observed map[string]int64
}
type raceReport struct {
	Chain    string           `json:"chain"`
	Mode     string           `json:"mode"`
	Heights  map[string]int64 `json:"heights"`
	Observed map[string]int64 `json:"observed_ms"`
	Rows     []RaceRow        `json:"races"`
}

func openRaces(path, chain string) (*raceLog, error) {
	l := &raceLog{file: path, chain: chain, rows: map[string]RaceRow{}, heads: map[string]int64{}, observed: map[string]int64{}}
	b, e := os.ReadFile(path)
	if os.IsNotExist(e) {
		return l, nil
	}
	if e != nil {
		return nil, e
	}
	var r raceReport
	if json.Unmarshal(b, &r) != nil || r.Chain != chain || len(r.Rows) > 1024 {
		return nil, errors.New("invalid relay race history")
	}
	for _, row := range r.Rows {
		if row.Status == "running" {
			row.Status = "interrupted"
		}
		l.rows[row.ID] = row
	}
	return l, nil
}
func (l *raceLog) report() raceReport {
	r := raceReport{l.chain, "unsigned", l.heads, l.observed, []RaceRow{}}
	for _, v := range l.rows {
		r.Rows = append(r.Rows, v)
	}
	sort.Slice(r.Rows, func(i, j int) bool {
		a, b := r.Rows[i], r.Rows[j]
		x, y := max(a.DetectedMS, a.Winner.CommitMS), max(b.DetectedMS, b.Winner.CommitMS)
		if x == y {
			return a.ID > b.ID
		}
		return x > y
	})
	return r
}
func (l *raceLog) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" || (r.URL.Path != "/races" && r.URL.Path != "/metrics") || r.Header.Get("Origin") != "" {
		http.NotFound(w, r)
		return
	}
	if r.URL.Path == "/metrics" {
		l.metrics(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	l.mu.Lock()
	b, _ := json.Marshal(l.report())
	l.mu.Unlock()
	_, _ = w.Write(b)
}
func (l *raceLog) store(row RaceRow, winner bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if prior, ok := l.rows[row.ID]; ok {
		if winner {
			prior.Winner = row.Winner
			row = prior
		} else {
			row.Winner = prior.Winner
		}
	}
	row.score()
	l.rows[row.ID] = row
	report := l.report()
	if len(report.Rows) > 1024 {
		for _, v := range report.Rows[1024:] {
			delete(l.rows, v.ID)
		}
		report.Rows = report.Rows[:1024]
	}
	b, err := json.Marshal(report)
	if err == nil {
		err = os.WriteFile(l.file+".tmp", b, 0600)
	}
	if err == nil {
		err = os.Rename(l.file+".tmp", l.file)
	}
	if err != nil {
		slog.Error("race history write failed", "error", err)
	}
	slog.Info("relay race", "record", row)
}

// Correlate successful events within the same message, not just the same
// transaction. Fee payers, other packet signers and memos are not identities.
func attributes(ev abci.Event) map[string]string {
	m := map[string]string{}
	for _, a := range ev.Attributes {
		if _, ok := m[a.Key]; ok {
			return nil
		}
		m[a.Key] = a.Value
	}
	return m
}
func eventWinner(block *core.ResultBlockResults, e ibc.Event) (string, *int, error) {
	if block == nil || block.Height != e.Height {
		return "", nil, errors.New("wrong outcome block")
	}
	want := "/ibc.core.channel.v1.MsgRecvPacket"
	if e.Kind == ibc.Acknowledge {
		want = "/ibc.core.channel.v1.MsgAcknowledgement"
	}
	var signer string
	var index *int
	for i, res := range block.TxsResults {
		if res == nil || res.Code != 0 {
			continue
		}
		for _, ev := range res.Events {
			if ev.Type != e.Kind {
				continue
			}
			a := attributes(ev)
			if a["packet_sequence"] != e.Sequence || a["packet_src_channel"] != e.Src.Channel || a["packet_dst_channel"] != e.Dst.Channel || a["packet_src_port"] != e.Src.PortID() || a["packet_dst_port"] != e.Dst.PortID() {
				continue
			}
			if index != nil || a["msg_index"] == "" {
				return "", nil, errors.New("ambiguous packet event")
			}
			idx := i
			index = &idx
			for _, other := range res.Events {
				if other.Type != "message" {
					continue
				}
				m := attributes(other)
				if m["msg_index"] == a["msg_index"] && m["action"] == want {
					if signer != "" || m["sender"] == "" {
						return "", nil, errors.New("ambiguous relay signer")
					}
					signer = m["sender"]
				}
			}
		}
	}
	if signer == "" {
		return "", index, errors.New("no matching message signer")
	}
	return signer, index, nil
}

func (w *worker) identify(ctx context.Context, e ibc.Event) raceWinner {
	win := raceWinner{Height: e.Height}
	next := e.Height + 1
	// The verified IBC-only observer stamps H with the time of header H+1.
	if w.cfg.ExecutionRPC != "" {
		win.CommitMS = e.Seen
	}
	var err error
	for attempt := 0; attempt < 10; attempt++ {
		if win.Signer == "" {
			res, x := w.local.BlockResults(ctx, &e.Height)
			if x == nil {
				win.Signer, win.Index, x = eventWinner(res, e)
			}
			err = x
		}
		if win.CommitMS == 0 {
			h, x := w.local.Commit(ctx, &next)
			if x == nil && h != nil && h.Header != nil && h.ChainID == w.cfg.Chain && h.Height == next {
				win.CommitMS = h.Time.UnixMilli()
			}
		}
		if win.CommitMS > 0 && win.Signer != "" {
			return win
		}
		select {
		case <-ctx.Done():
			win.Gap = "lookup cancelled"
			return win
		case <-time.After(time.Second):
		}
	}
	win.Gap = fmt.Sprintf("incomplete outcome: signer=%v commit_ms=%d", err, win.CommitMS)
	return win
}
