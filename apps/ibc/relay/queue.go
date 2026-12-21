package relay

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

// Pending only spans the observer window. Keep the first missing sequence
// and cumulative counts after eviction, never an unbounded overflow queue.
type coverage struct {
	Pending      []ibc.Event `json:"pending,omitempty"`
	FirstMissing string      `json:"first_missing,omitempty"`
	Missing      uint64      `json:"missing"`
	Recovered    uint64      `json:"recovered"`
}

func (l *ledger) configureQueue(c Config) {
	l.limits = map[string]int{}
	for _, r := range c.Routes {
		for _, end := range []ibc.End{r.A, r.B} {
			if end.Chain == l.Chain {
				limit := c.TimeoutLimits[end.Channel]
				if limit == 0 {
					limit = maxJobs
				}
				l.limits[end.Channel] = limit
			}
		}
	}
	l.publishMetrics()
}

func (l *ledger) timeoutLimit(channel string) int {
	if n := l.limits[channel]; n > 0 {
		return n
	}
	return maxJobs
}

// The worker owns this derived index. Rebuild it from the durable queue
// after replay. A healthy route need not scan a stalled route's open sends.
type queueIndex struct {
	byChannel map[string]map[string]struct{}
	counts    map[string]int
	timeouts  map[string]int
}

func localChannel(j Job) string {
	if j.Kind == "recv" {
		return j.Hint.Dst.Channel
	}
	return j.Hint.Src.Channel
}

func (i *queueIndex) add(id string, j Job) {
	ch := localChannel(j)
	if i.byChannel[ch] == nil {
		i.byChannel[ch] = make(map[string]struct{})
	}
	i.byChannel[ch][id] = struct{}{}
	i.counts[j.Kind]++
	if j.Kind == "timeout" {
		i.timeouts[ch]++
	}
}

func (i *queueIndex) remove(id string, j Job) {
	ch := localChannel(j)
	delete(i.byChannel[ch], id)
	i.counts[j.Kind]--
	if j.Kind == "timeout" {
		i.timeouts[ch]--
	}
}

func (l *ledger) reindex() {
	l.index = queueIndex{byChannel: make(map[string]map[string]struct{}), counts: make(map[string]int), timeouts: make(map[string]int)}
	for id, j := range l.Queue {
		l.index.add(id, j)
	}
}

// A rejected send must remain retryable even while other channels progress.
// Match by packet ID across restarts, since observation timestamps can change.
func (l *ledger) updateCoverage(todo []Job, local ibc.Snapshot, current map[ibc.Event]bool) bool {
	if len(l.Coverage) == 0 && len(todo) == 0 {
		return false
	}
	rejected := map[string][]ibc.Event{}
	retry := map[string]bool{}
	for _, j := range todo {
		id := j.id()
		if _, ok := l.Queue[id]; ok {
			continue
		}
		if _, ok := l.Attempts[id]; ok {
			continue
		}
		e := j.Hint
		delete(current, e)
		if retry[id] {
			continue
		}
		retry[id] = true
		rejected[e.Src.Channel] = append(rejected[e.Src.Channel], e)
		if l.Coverage == nil {
			l.Coverage = map[string]*coverage{}
		}
		if l.Coverage[e.Src.Channel] == nil {
			l.Coverage[e.Src.Channel] = &coverage{}
		}
	}
	dirty := false
	for channel, c := range l.Coverage {
		if slices.Equal(c.Pending, rejected[channel]) {
			continue
		}
		for _, e := range c.Pending {
			j := Job{"timeout", e}
			id := j.id()
			if retry[id] || terminal(j, local) {
				continue
			}
			_, queued := l.Queue[id]
			_, spent := l.Attempts[id]
			if queued || spent {
				c.Recovered++
			} else {
				if c.FirstMissing == "" {
					c.FirstMissing = e.Sequence
				}
				c.Missing++
			}
		}
		c.Pending = rejected[channel]
		dirty = true
	}
	return dirty
}

// A receipt closes the timeout risk even if the source has yet to see
// the acknowledgement. Don't report a missing send when the window rolls.
func (l *ledger) settleRejected(r ibc.Route, peer ibc.Snapshot) bool {
	c := l.Coverage[r.A.Channel]
	if c == nil {
		return false
	}
	n := len(c.Pending)
	c.Pending = slices.DeleteFunc(c.Pending, func(e ibc.Event) bool {
		if e.Dst != r.B || !terminal(Job{"recv", e}, peer) {
			return false
		}
		if l.observed != nil {
			l.observed[e] = true
		}
		return true
	})
	return len(c.Pending) != n
}

func (l *ledger) publishMetrics() {
	if l.limits == nil {
		return
	}
	var b strings.Builder
	counts, depth := l.index.counts, l.index.timeouts
	for _, kind := range []string{"recv", "ack", "timeout"} {
		fmt.Fprintf(&b, "streamer_ibc_queue_depth{worker=%q,kind=%q} %d\n", l.Chain, kind, counts[kind])
	}

	for channel, limit := range l.limits {
		c := l.Coverage[channel]
		if c == nil {
			c = &coverage{}
		}
		var first uint64
		if len(c.Pending) > 0 {
			first, _ = strconv.ParseUint(c.Pending[0].Sequence, 10, 64)
		}
		missing, _ := strconv.ParseUint(c.FirstMissing, 10, 64)
		metric := func(name string, value any) {
			fmt.Fprintf(&b, "streamer_ibc_timeout_%s{worker=%q,channel=%q} %v\n", name, l.Chain, channel, value)
		}
		metric("depth", depth[channel])
		metric("limit", limit)
		metric("pending", len(c.Pending))
		metric("first_pending_sequence", first)
		metric("first_missing_sequence", missing)
		metric("missing_total", c.Missing)
		metric("recovered_total", c.Recovered)
	}
	l.metrics.Store(b.String())
}
