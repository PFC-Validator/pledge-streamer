package main

import (
	"regexp"
	"sort"
	"strings"
)

// Memos are self-reported software hints. A shared memo is not proof of
// common ownership. Distinguish generic software/version strings explicitly.
type memoHint struct {
	name           string
	match, generic *regexp.Regexp
}

func softwareHint(name, token string) memoHint {
	version := `(?:[\s/:(-]*v?[0-9]+(?:\.[0-9]+)*(?:[-+][a-z0-9._-]+)?\)?)?`
	return memoHint{name, regexp.MustCompile(`(?i)\b(?:` + token + `)\b`), regexp.MustCompile(`(?i)^(?:` + token + `)` + version + `$`)}
}

var memoHints = []memoHint{
	softwareHint("Hermes", `hermes|ibc-relayer-cli`),
	softwareHint("Go relayer", `rly|go[ -]relayer|cosmos/relayer`),
	softwareHint("Streamer", `(?:pledge[ -])?streamer|pledge streaming - next gen ibc relayer`),
	softwareHint("TypeScript relayer", `ts-relayer|typescript relayer`),
	softwareHint("Voyager", `union[ /-]voyager|voyager`),
}

type walletID struct {
	Chain  string `json:"chain"`
	Signer string `json:"signer"`
}
type groupKey struct {
	memo     string
	fallback walletID
}

func classifyMemo(chain, signer, memo string) (groupKey, string, bool) {
	memo = strings.TrimSpace(memo)
	if memo == "" {
		return groupKey{fallback: walletID{chain, signer}}, "Unknown", false
	}
	key := groupKey{memo: memo}
	name, generic := "Unknown", false
	for _, hint := range memoHints {
		if !hint.match.MatchString(memo) {
			continue
		}
		if name != "Unknown" {
			return key, "Unknown", false
		}
		name, generic = hint.name, hint.generic.MatchString(memo)
	}
	if memo == "Pledge Streaming - Next gen IBC Relayer" {
		generic = false
	}
	if name == "Hermes" && strings.HasPrefix(strings.ToLower(memo), "hermes ") && strings.HasSuffix(memo, "(https://hermes.informal.systems)") {
		generic = true
	}
	return key, name, generic
}

type credits struct {
	Receive legStats `json:"receive"`
	Ack     legStats `json:"ack"`
}

func (c *credits) add(ack bool, value *int64) {
	if ack {
		c.Ack.add(value)
	} else {
		c.Receive.add(value)
	}
}
func (c *credits) finish()    { c.Receive.finish(); c.Ack.finish() }
func (c *credits) count() int { return c.Receive.Count + c.Ack.Count }

type participants struct {
	credits
	Wallets []walletID `json:"wallets"`
	Chains  []string   `json:"chains"`
	seen    map[walletID]bool
}

func (p *participants) add(w walletID, ack bool, value *int64) {
	if p.seen == nil {
		p.seen = map[walletID]bool{}
	}
	p.seen[w] = true
	p.credits.add(ack, value)
}
func (p *participants) finish() {
	p.credits.finish()

	for w := range p.seen {
		p.Wallets = append(p.Wallets, w)
	}
	p.seen = nil
	sort.Slice(p.Wallets, func(i, j int) bool {
		a, b := p.Wallets[i], p.Wallets[j]
		if a.Chain != b.Chain {
			return a.Chain < b.Chain
		}
		return a.Signer < b.Signer
	})
	for _, w := range p.Wallets {
		if n := len(p.Chains); n == 0 || p.Chains[n-1] != w.Chain {
			p.Chains = append(p.Chains, w.Chain)
		}
	}
}

type groupScore struct {
	Label    string `json:"label"`
	Memo     string `json:"memo"`
	Software string `json:"software"`
	Generic  bool   `json:"generic"`
	participants
}
type softwarePath struct {
	discoveredPath
	credits
}
type memoExample struct {
	Text  string `json:"text"`
	RPC   bool   `json:"rpc"`
	Chain string `json:"chain"`
	Count int    `json:"count"`
}
type softwareScore struct {
	Missing      int           `json:"missing_memo,omitempty"`
	Empty        int           `json:"empty_memo,omitempty"`
	Excluded     int           `json:"excluded_memo,omitempty"`
	Unrecognised int           `json:"unrecognised_software,omitempty"`
	Recovered    int           `json:"recovered_legs,omitempty"`
	Software     string        `json:"software"`
	Examples     []memoExample `json:"examples,omitempty"`
	Unavailable  int           `json:"unavailable"`
	examples     map[memoExample]int
	participants
	Paths  []*softwarePath `json:"paths"`
	byPath map[discoveredPath]*softwarePath
}
type attribution struct {
	Operators  []*operatorScore `json:"operators"`
	byOwner    map[string]*operatorScore
	Active     int              `json:"active_relayers"`
	Groups     []*groupScore    `json:"groups"`
	Software   []*softwareScore `json:"software"`
	byGroup    map[groupKey]*groupScore
	bySoftware map[string]*softwareScore
}

func (a *attribution) credit(path packetPath, w walletID, k groupKey, name string, generic, ack bool, value *int64) {
	a.creditRoute(discoveredPath{packetPath: path}, w, k, name, generic, ack, value)
}
func (a *attribution) creditRoute(path discoveredPath, w walletID, k groupKey, name string, generic, ack bool, value *int64) {
	if a.byGroup == nil {
		a.byGroup = map[groupKey]*groupScore{}
		a.bySoftware = map[string]*softwareScore{}
	}
	group := a.byGroup[k]
	if group == nil {
		group = &groupScore{Label: k.memo, Memo: k.memo, Software: name, Generic: generic}
		if k.memo == "" {
			group.Label = w.Signer
		}
		a.byGroup[k] = group
	}
	group.add(w, ack, value)
	sw := a.bySoftware[name]
	if sw == nil {
		sw = &softwareScore{Software: name, byPath: map[discoveredPath]*softwarePath{}}
		a.bySoftware[name] = sw
	}
	sw.add(w, ack, value)
	row := sw.byPath[path]
	if row == nil {
		row = &softwarePath{discoveredPath: path}
		sw.byPath[path] = row
	}
	row.add(ack, value)
}

func (a *attribution) finalize() {
	a.finishOperators()
	// Count each signing wallet once. Collapse only an unambiguous,
	// distinctive memo shared by several wallets in this scope. Retain
	// separate raw memo groups for the leaderboard and software panels.
	walletLabels := map[walletID]string{}
	a.Groups = make([]*groupScore, 0, len(a.byGroup))
	for _, g := range a.byGroup {
		g.finish()
		for _, w := range g.Wallets {
			label := walletLabels[w]
			if !g.Generic && g.Memo != "" {
				if label != "" && label != g.Memo {
					label = "\x00"
				} else {
					label = g.Memo
				}
			}
			walletLabels[w] = label
		}
		a.Groups = append(a.Groups, g)
	}
	for _, g := range a.Operators {
		if g.ID != "" {
			for _, w := range g.Wallets {
				walletLabels[w] = "\x00operator/" + g.ID
			}
		}
	}
	distinct := map[string]bool{}
	a.Active = 0
	for _, label := range walletLabels {
		if label == "" || label == "\x00" {
			a.Active++
		} else {
			distinct[label] = true
		}
	}
	a.Active += len(distinct)
	sort.Slice(a.Groups, func(i, j int) bool {
		x, y := a.Groups[i], a.Groups[j]
		if x.count() != y.count() {
			return x.count() > y.count()
		}
		if x.Label != y.Label {
			return x.Label < y.Label
		}
		if x.Memo != y.Memo {
			return x.Memo < y.Memo
		}
		return x.Chains[0] < y.Chains[0]
	})
	a.Software = make([]*softwareScore, 0, len(a.bySoftware))
	for _, s := range a.bySoftware {
		s.finish()
		s.finishExamples()
		for _, p := range s.byPath {
			p.finish()
			s.Paths = append(s.Paths, p)
		}
		sort.Slice(s.Paths, func(i, j int) bool {
			x, y := s.Paths[i], s.Paths[j]
			if x.count() != y.count() {
				return x.count() > y.count()
			}
			return x.Source+"/"+x.Destination+"/"+x.SourceChannel+"/"+x.DestinationChannel < y.Source+"/"+y.Destination+"/"+y.SourceChannel+"/"+y.DestinationChannel
		})
		s.byPath = nil
		a.Software = append(a.Software, s)
	}
	sort.Slice(a.Software, func(i, j int) bool {
		x, y := a.Software[i], a.Software[j]
		if x.count() != y.count() {
			return x.count() > y.count()
		}
		return x.Software < y.Software
	})
	a.byGroup = nil
	a.bySoftware = nil
}

func (s *softwareScore) observeMemo(memo, sample, chain string) {
	e := memoExample{Text: strings.TrimSpace(memo), Chain: chain}
	if e.Text == "" {
		e.Text = strings.TrimSpace(sample)
		e.RPC = true
	}
	if e.Text == "" {
		s.Unavailable++
		return
	}
	if s.examples == nil {
		s.examples = map[memoExample]int{}
	}
	s.examples[e]++
}
func (s *softwareScore) finishExamples() {
	for e, n := range s.examples {
		e.Count = n
		s.Examples = append(s.Examples, e)
	}
	sort.Slice(s.Examples, func(i, j int) bool {
		x, y := s.Examples[i], s.Examples[j]
		if x.RPC != y.RPC {
			return !x.RPC
		}
		if x.Count != y.Count {
			return x.Count > y.Count
		}
		if x.Text != y.Text {
			return x.Text < y.Text
		}
		return x.Chain < y.Chain
	})
	if len(s.Examples) > 8 {
		s.Examples = s.Examples[:8]
	}
	s.examples = nil
}
