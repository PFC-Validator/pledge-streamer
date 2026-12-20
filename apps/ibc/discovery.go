package ibc

import (
	"encoding/json"
	"net/http"
	"regexp"
	"sort"
	"strconv"
)

// Keep discovery independent of the relay event budget. Even a block
// containing more than this many other packets cannot displace a relay hint.
const MaxDiscoveryEvents = 1024

// Observation describes one end of a classic IBC packet. Channel numbers
// alone cannot establish the remote chain ID. Neither packet data, ACK
// contents nor signer addresses belong on this feed.
type Observation struct {
	Kind       string `json:"kind"`
	SrcPort    string `json:"src_port"`
	DstPort    string `json:"dst_port"`
	SrcChannel string `json:"src_channel"`
	DstChannel string `json:"dst_channel"`
	Sequence   string `json:"sequence"`
	Height     int64  `json:"height"`
	Seen       int64  `json:"seen_ms"`
}

type Discovery struct {
	Chain          string        `json:"chain_id"`
	Height         int64         `json:"height"`
	Seen           int64         `json:"seen_ms"`
	Gaps           int64         `json:"missing_blocks"`
	Rejected       int64         `json:"rejected_blocks"`
	Evicted        int64         `json:"evicted_events"`
	DroppedThrough int64         `json:"dropped_through"`
	Events         []Observation `json:"events"`
}

var portID = regexp.MustCompile(`^[a-zA-Z0-9._+#[\]<>-]{2,128}$`)

func (d *Discovery) add(kind string, v map[string]string, c Clock) {
	src, dst := v["packet_src_channel"], v["packet_dst_channel"]
	sp, dp := v["packet_src_port"], v["packet_dst_port"]
	if !channelID.MatchString(src) || !channelID.MatchString(dst) || !portID.MatchString(sp) || !portID.MatchString(dp) {
		return
	}
	if len(d.Events) >= MaxDiscoveryEvents {
		d.Evicted++
		d.DroppedThrough = c.Height
		return
	}
	d.Events = append(d.Events, Observation{kind, sp, dp, src, dst, v["packet_sequence"], c.Height, c.Seen})
}

// merge runs under the observer lock only after the block is accepted.
func (d *Discovery) merge(batch Discovery, first int64) {
	for len(d.Events)+len(batch.Events) > MaxDiscoveryEvents || len(d.Events) > 0 && d.Events[0].Height < first {
		d.DroppedThrough = d.Events[0].Height
		d.Evicted++
		d.Events[0] = Observation{}
		d.Events = d.Events[1:]
	}
	if batch.Evicted > 0 {
		d.Evicted += batch.Evicted
		d.DroppedThrough = batch.DroppedThrough
	}
	d.Events = append(d.Events, batch.Events...)
}

// Discovery returns events strictly newer than after. The last processed
// height advances even for blocks with no packets. A cursor behind
// DroppedThrough has missed at least one event.
func (o *Observer) Discovery(after int64) Discovery {
	o.mu.RLock()
	defer o.mu.RUnlock()
	d := o.discovery
	d.Chain, d.Gaps, d.Rejected = o.s.Chain, o.s.Gaps, o.s.Rejected
	if n := len(o.s.Blocks); n > 0 {
		c := o.s.Blocks[n-1]
		d.Height, d.Seen = c.Height, c.Seen
	}
	i := sort.Search(len(d.Events), func(i int) bool { return d.Events[i].Height > after })
	d.Events = append([]Observation{}, d.Events[i:]...)
	return d
}

func (o *Observer) RegisterDiscovery(m *http.ServeMux) {
	m.HandleFunc("GET /ibc/discovery", func(w http.ResponseWriter, r *http.Request) {
		var after int64
		if s := r.URL.Query().Get("after"); s != "" {
			n, err := strconv.ParseInt(s, 10, 64)
			if err != nil || n < 0 {
				http.Error(w, "invalid height", http.StatusBadRequest)
				return
			}
			after = n
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(o.Discovery(after))
	})
}
