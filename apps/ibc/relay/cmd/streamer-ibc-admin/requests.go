package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"time"
)

// Request only high-level actions. Each chain adapter owns its own keys,
// sequence, proof checks, simulation, fee accounting and transaction journal.
type intent struct{ Action, From, To, Channel, Sequence string }
type budget struct{ Chain, Denom, Limit string }
type job struct {
	ID                              string
	Created                         time.Time
	Expires                         time.Time
	Intent                          intent
	Port, Version, Ordering         string
	Destination, Client, Connection string
	Budgets                         []budget
	State                           string
	Reports                         []report
}
type report struct {
	ID, Chain, State string
	Hashes           []string
}

var txHash = regexp.MustCompile("^[A-Fa-f0-9]{64}$")

func (s *server) plan(i intent, now time.Time) (job, error) {
	f := s.snapshot()
	if now.Sub(f.At) > 20*time.Second || f.At.IsZero() {
		return job{}, errors.New("reader poll expired")
	}
	ok := 0
	for _, n := range f.Nodes {
		if (n.ID == i.From || n.ID == i.To) && n.Problem == "" {
			ok++
		}
	}
	if ok != 2 {
		return job{}, errors.New("two healthy readers required")
	}
	j := job{Intent: i, Port: "transfer", Version: "ics20-1", Ordering: "unordered", State: "Draft"}
	if i.Action == "open" {
		if !slices.Contains(f.Pairs, [2]string{i.From, i.To}) || i.Channel != "" || i.Sequence != "" {
			return job{}, errors.New("pair not allowed")
		}
		for _, l := range f.Links {
			a, b := l.Ends[0], l.Ends[1]
			if a.Chain == i.From && b.Chain == i.To || a.Chain == i.To && b.Chain == i.From {
				return job{}, errors.New("existing path configured")
			}
		}
	} else {
		if now.Sub(f.Scanned) > 90*time.Second {
			return job{}, errors.New("channel query expired")
		}
		valid := false
		for _, l := range f.Links {
			if !l.Open || len(l.Issues) != 0 {
				continue
			}
			a, b := l.Ends[0], l.Ends[1]
			if a.Chain != i.From {
				a, b = b, a
			}
			if a.Chain != i.From || b.Chain != i.To || a.Channel != i.Channel || a.Status != "Active" || b.Status != "Active" {
				continue
			}
			j.Destination = b.Channel
			j.Client = a.Client
			j.Connection = a.Connection
			if i.Action == "update" && i.Sequence == "" {
				valid = true
			}
			for _, p := range l.Pending {
				if p.From == i.From && p.Channel == i.Channel && p.Sequence == i.Sequence && sequence(i.Sequence) &&
					(i.Action == "ack" && p.State == "Relay acknowledgement" || i.Action == "recover" && p.State == "Receive or timeout") {
					valid = true
				}
			}
		}
		if !valid {
			return job{}, errors.New("action unavailable for this channel, client or sequence")
		}
	}
	chains := []string{i.From}
	if i.Action == "open" || i.Action == "recover" {
		chains = append(chains, i.To)
	}
	for _, id := range chains {
		for _, n := range f.Nodes {
			if n.ID == id {
				j.Budgets = append(j.Budgets, budget{id, n.Denom, n.MaxFee})
			}
		}
	}
	return j, nil
}

func (s *server) save(j job) error {
	next := slices.Clone(s.jobs)
	idx := slices.IndexFunc(next, func(v job) bool { return v.ID == j.ID })
	if idx < 0 {
		next = append(next, j)
	} else {
		next[idx] = j
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return err
	}
	dir := filepath.Dir(s.path)
	file, err := os.CreateTemp(dir, ".ibc-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err = file.Write(raw); err == nil {
		err = file.Sync()
	}
	if ce := file.Close(); err == nil {
		err = ce
	}
	if err != nil {
		return err
	}
	if err = os.Rename(file.Name(), s.path); err != nil {
		return err
	}
	s.jobs = next
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
func (s *server) adapter(ctx context.Context, phase string, j job, b budget) (report, error) {
	n := s.cfg.net(b.Chain)
	if n.Socket == "" || n.MaxFee == 0 {
		return report{}, errors.New("signer disabled")
	}
	tr := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", n.Socket)
	}}
	c := http.Client{Transport: tr, Timeout: 5 * time.Second, CheckRedirect: client.CheckRedirect}
	j.State = ""
	j.Reports = nil
	data, err := json.Marshal(struct {
		Local string
		Plan  job
	}{b.Chain, j})
	if err != nil {
		return report{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "http://localhost/v1/ibc/"+phase, bytes.NewReader(data))
	if err != nil {
		return report{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", j.ID)
	res, err := c.Do(req)
	if err != nil {
		return report{}, errors.New("chain adapter unreachable")
	}
	defer res.Body.Close()
	var v report
	buf, err := io.ReadAll(io.LimitReader(res.Body, 16384))
	if err != nil || len(buf) >= 16384 || res.StatusCode != 200 || json.Unmarshal(buf, &v) != nil || v.Chain != b.Chain || v.ID != j.ID || len(v.Hashes) > 64 {
		return report{}, errors.New("invalid chain receipt")
	}
	for _, h := range v.Hashes {
		if !txHash.MatchString(h) {
			return report{}, errors.New("invalid transaction hash")
		}
	}
	if phase == "prepare" {
		if v.State != "ready" || len(v.Hashes) > 0 {
			return report{}, errors.New("chain preflight declined")
		}
	} else if !slices.Contains([]string{"pending", "failed", "confirmed"}, v.State) || v.State == "confirmed" && len(v.Hashes) == 0 {
		return report{}, errors.New("unconfirmed response")
	}
	return v, nil
}
func (s *server) change(ctx context.Context, cmd string, i intent, id string) (job, error) {
	s.ops.Lock()
	defer s.ops.Unlock()
	now := time.Now().UTC()
	if cmd == "draft" {
		if len(s.jobs) >= 5000 {
			return job{}, errors.New("journal full")
		}
		j, err := s.plan(i, now)
		if err != nil {
			return job{}, err
		}
		for _, old := range s.jobs {
			if old.Intent == i && old.State != "Cancelled" && old.State != "Confirmed" && old.State != "Failed" && (old.State != "Draft" || now.Before(old.Expires)) {
				return job{}, errors.New("request already exists")
			}
		}
		var key [16]byte
		if _, err = rand.Read(key[:]); err != nil {
			return job{}, err
		}
		j.ID = hex.EncodeToString(key[:])
		j.Created = now
		j.Expires = now.Add(10 * time.Minute)
		return j, s.save(j)
	}
	idx := slices.IndexFunc(s.jobs, func(j job) bool { return j.ID == id })
	if idx < 0 {
		return job{}, errors.New("unknown request")
	}
	j := s.jobs[idx]
	if cmd == "cancel" && j.State == "Draft" {
		j.State = "Cancelled"
		return j, s.save(j)
	}
	if s.token == "" {
		return job{}, errors.New("execution disabled")
	}
	phase := "status"
	if cmd == "execute" && j.State == "Draft" {
		fresh, err := s.plan(j.Intent, now)
		if err != nil || !now.Before(j.Expires) || !slices.Equal(fresh.Budgets, j.Budgets) || fresh.Destination != j.Destination || fresh.Client != j.Client || fresh.Connection != j.Connection {
			return job{}, errors.New("expired or changed plan")
		}
		for _, b := range j.Budgets {
			if _, err = s.adapter(ctx, "prepare", j, b); err != nil {
				return job{}, err
			}
		}
		if !time.Now().Before(j.Expires) {
			return job{}, errors.New("approval expired")
		}
		// Record intent before dispatch. Ambiguous sends are reconciled via status only.
		j.State = "Reconciling"
		if err = s.save(j); err != nil {
			return job{}, err
		}
		phase = "execute"
	} else if cmd != "status" || j.State != "Reconciling" && j.State != "Pending" {
		return job{}, errors.New("request state conflict")
	}
	j.Reports = nil
	complete, failed, uncertain, waiting := true, false, false, false
	for _, b := range j.Budgets {
		v, err := s.adapter(ctx, phase, j, b)
		if err != nil {
			uncertain = true
			complete = false
			continue
		}
		j.Reports = append(j.Reports, v)
		complete = complete && v.State == "confirmed"
		failed = failed || v.State == "failed"
		waiting = waiting || v.State == "pending"
	}
	switch {
	case uncertain:
		j.State = "Reconciling"
	case complete:
		j.State = "Confirmed"
	case waiting:
		j.State = "Pending"
	case failed:
		j.State = "Failed"
	}
	return j, s.save(j)
}
