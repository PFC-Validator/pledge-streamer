package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

type path struct {
	Source      string `json:"source_network"`
	SrcChain    string `json:"source_chain"`
	Src         string `json:"source_channel"`
	Destination string `json:"destination_network"`
	DstChain    string `json:"destination_chain"`
	Dst         string `json:"destination_channel"`
}

func (p path) matches(q channel.Packet) bool {
	return q.SourcePort == "transfer" && q.DestinationPort == "transfer" && p.Src == q.SourceChannel && p.Dst == q.DestinationChannel && len(q.Data) <= 65536 && q.ValidateBasic() == nil
}

type evidence struct {
	Height     int64      `json:"proof_height,omitempty"`
	Root       []byte     `json:"app_hash,omitempty"`
	Proof      []byte     `json:"proof_commitment,omitempty"`
	HeaderTime *time.Time `json:"header_time,omitempty"`
}
type message struct {
	path
	Phase  string         `json:"phase"`
	Block  int64          `json:"block"`
	Packet channel.Packet `json:"packet"`
	evidence
}
type timing struct {
	EntryHash string `json:"entry_tx_hash,omitempty"`
	EntryGap  bool   `json:"entry_gap"`
	EntryLead *int64 `json:"verified_entry_lead_us"`
	path
	Sequence      uint64     `json:"sequence"`
	Digest        string     `json:"payload_sha256"`
	Commitment    string     `json:"commitment_sha256"`
	SourceHeight  int64      `json:"source_height,omitempty"`
	Received      *time.Time `json:"intent_received_at"`
	Verified      *time.Time `json:"commitment_verified_at"`
	Entry         *time.Time `json:"first_checktx_entry_at"`
	Admitted      *time.Time `json:"first_checktx_admitted_at"`
	AdmissionHash string     `json:"admission_tx_hash,omitempty"`
	Committed     *time.Time `json:"committed_at"`
	DestHeight    int64      `json:"destination_height,omitempty"`
	Written       *time.Time `json:"ack_written_at"`
	Ack           *time.Time `json:"ack_observed_at"`
	HintLead      *int64     `json:"hint_lead_us"`
	Lead          *int64     `json:"verified_lead_us"`
	Gap           bool       `json:"admission_gap"`
}
type row struct {
	timing
	Packet channel.Packet `json:"packet"`
	evidence
	created time.Time
}
type status struct {
	Entries      bool      `json:"entries_connected"`
	EntryGaps    uint64    `json:"entry_gaps"`
	UnmatchedACK uint64    `json:"unmatched_acks"`
	Results      int64     `json:"results_height"`
	Network      string    `json:"network"`
	Chain        string    `json:"chain_id"`
	Height       int64     `json:"height"`
	Updated      time.Time `json:"last_tip_at"`
	Connected    bool      `json:"admissions_connected"`
	Gaps         uint64    `json:"stream_gaps"`
	BlockGaps    uint64    `json:"block_gaps"`
	Failures     uint64    `json:"delivery_failures"`
	ProofErrors  uint64    `json:"proof_errors"`
	Rejected     uint64    `json:"rejected"`
	Evictions    uint64    `json:"evictions"`
	Sent         uint64    `json:"delivered"`
}
type book struct {
	sync.Mutex
	status
	gapAt      time.Time
	entryGapAt time.Time
	rows       map[string]*row
}

func (b *book) record(m message, at time.Time, hash string) {
	b.Lock()
	defer b.Unlock()
	q := m.Packet
	key := fmt.Sprintf("%s/%s/%d/%x", m.Source, m.Src, q.Sequence, channel.CommitPacket(nil, q))
	r := b.rows[key]
	if r == nil {
		if len(b.rows) >= 256 {
			var oldest string
			for k, v := range b.rows {
				if oldest == "" || v.created.Before(b.rows[oldest].created) {
					oldest = k
				}
			}
			delete(b.rows, oldest)
			b.Evictions++
		}
		r = &row{timing: timing{path: m.path, Sequence: q.Sequence, Digest: fmt.Sprintf("%x", sha256.Sum256(q.Data)), Commitment: fmt.Sprintf("%x", channel.CommitPacket(nil, q))}, Packet: q, created: time.Now()}
		b.rows[key] = r
	}
	switch m.Phase {
	case "hint", "proof":
		if r.Received == nil {
			r.Received = &at
			r.SourceHeight = m.Block
		}
		if m.Phase == "proof" && r.Verified == nil {
			r.evidence = m.evidence
			r.SourceHeight = m.Block
			now := time.Now().UTC()
			r.Verified = &now
		}
	case "entry":
		if r.Entry == nil || at.Before(*r.Entry) {
			r.Entry = &at
			r.EntryHash = hash
		}
	case "admission":
		if r.Admitted == nil || at.Before(*r.Admitted) {
			r.Admitted = &at
			r.AdmissionHash = hash
		}
	case "recv_packet":
		if r.Committed == nil {
			r.Committed = &at
			r.DestHeight = m.Block
		}
	case "write_acknowledgement":
		if r.Written == nil {
			r.Written = &at
		}
	case "acknowledge_packet":
		if r.Ack == nil {
			r.Ack = &at
		}
	}
	if r.Entry != nil && r.Received != nil {
		start, end := *r.Received, *r.Entry
		if start.After(end) {
			start, end = end, start
		}
		if !b.entryGapAt.Before(start.Add(-time.Second)) && !b.entryGapAt.After(end.Add(time.Second)) {
			r.EntryGap = true
		}
		if r.Verified != nil {
			v := r.Entry.Sub(*r.Verified).Microseconds()
			r.EntryLead = &v
		}
	}
	if r.Admitted != nil && r.Received != nil {
		start, end := *r.Received, *r.Admitted
		if start.After(end) {
			start, end = end, start
		}
		if !b.gapAt.Before(start.Add(-time.Second)) && !b.gapAt.After(end.Add(time.Second)) {
			r.Gap = true
		}
		d := r.Admitted.Sub(*r.Received).Microseconds()
		r.HintLead = &d
		if r.Verified != nil {
			v := r.Admitted.Sub(*r.Verified).Microseconds()
			r.Lead = &v
		}
	}
	// Log only metadata, never packet bytes, proofs or account identifiers.
	if r.Committed != nil || m.Phase == "proof" {
		data, _ := json.Marshal(r.timing)
		fmt.Println(string(data))
	}
}
func (b *book) serve(w http.ResponseWriter, r *http.Request) {
	if r.Host != "127.0.0.1:8819" || r.Header.Get("Origin") != "" {
		http.Error(w, "local only", 403)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	b.Lock()
	s := b.status
	rows := []row{}
	timings := []timing{}
	for _, v := range b.rows {
		if time.Since(v.created) > 30*time.Minute {
			continue
		}
		if r.URL.Path == "/intents" {
			if v.Received != nil {
				rows = append(rows, *v)
			}
		} else {
			timings = append(timings, v.timing)
		}
	}
	b.Unlock()
	var out any = timings
	if r.URL.Path == "/intents" {
		out = rows
	}
	_ = json.NewEncoder(w).Encode(struct {
		status
		Rows any `json:"rows"`
	}{s, out})
}
