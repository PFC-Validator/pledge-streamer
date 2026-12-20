package gqlapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"gopkg.in/yaml.v3"
)

// A project runs in its own process with a read-only archive connection and
// an independent projection database. Only the operator supplies the owner.
type Project struct {
	plan          projectPlan
	lane          store.Lane
	path, digest  string
	source, index *pgxpool.Pool
	id            int64
}
type projectPlan struct {
	API     string `yaml:"apiVersion"`
	Name    string
	Version int
	Source  struct {
		Slug        string
		ChainID     string `yaml:"chainId"`
		Incarnation int
		FromHeight  int32 `yaml:"fromHeight"`
	}
	Collections []collection
}
type collection struct {
	Name, Type, Input string
	Where             struct {
		Success   bool
		EventType string `yaml:"eventType"`
	}
	Fields      map[string]projectField
	Filters     []string
	MaxPageSize int32 `yaml:"maxPageSize"`
}
type projectField struct {
	Attribute, Type string
	Required        bool
}

func (c collection) names() []string {
	names := make([]string, 0, len(c.Fields))
	for k := range c.Fields {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

var (
	projectName = regexp.MustCompile("^[a-z][a-z0-9-]{0,47}$")
	fieldName   = regexp.MustCompile("^[a-z][A-Za-z0-9]{0,47}$")
	typeName    = regexp.MustCompile("^[A-Z][A-Za-z0-9]{0,47}$")
)

func LoadProject(path, owner string, lane store.Lane) (*Project, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(raw) > 65536 {
		return nil, errors.New("project manifest exceeds 64 KiB or is unreadable")
	}
	var plan projectPlan
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&plan); err != nil {
		return nil, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected one project document")
	}
	s := plan.Source
	if plan.API != "pledge/v1" || !projectName.MatchString(owner) || !projectName.MatchString(plan.Name) || plan.Version < 1 || plan.Version > 1000000 || len(plan.Collections) < 1 || len(plan.Collections) > 8 {
		return nil, errors.New("invalid project metadata or collection count")
	}
	module := moduleFor(s.Slug, s.ChainID)
	if module.attributes == nil || s.Slug != lane.Slug || s.ChainID != lane.ChainID || s.Incarnation != lane.Incarnation || int64(s.FromHeight) < lane.AnchorHeight {
		return nil, errors.New("project does not match the pinned Verona archive or starts before the checkpoint")
	}
	roots := map[string]bool{"indexstatus": true}
	types := map[string]bool{"Query": true, "String": true, "Int": true, "Float": true, "Boolean": true, "ID": true, "PageInfo": true, "IndexStatus": true}
	for _, c := range plan.Collections {
		if !fieldName.MatchString(c.Name) || roots[strings.ToLower(c.Name)] || !typeName.MatchString(c.Type) || types[c.Type] || types[c.Type+"Page"] {
			return nil, fmt.Errorf("invalid or duplicate collection name or type %q", c.Name)
		}
		roots[strings.ToLower(c.Name)] = true
		types[c.Type], types[c.Type+"Page"] = true, true
		if err := c.validate(module.attributes); err != nil {
			return nil, fmt.Errorf("%s: %w", c.Name, err)
		}
	}
	// Hash the normalized definition so YAML formatting cannot invalidate an index.
	canonical, err := json.Marshal(struct {
		Owner string
		Lane  store.Lane
		Plan  projectPlan
	}{owner, lane, plan})
	if err != nil {
		return nil, err
	}
	return &Project{plan: plan, lane: lane, digest: fmt.Sprintf("%x", sha256.Sum256(canonical)), path: fmt.Sprintf("/v%d/%s/teams/%s/%s/graphql", plan.Version, s.Slug, owner, plan.Name)}, nil
}

func (c collection) validate(attributes map[string]string) error {
	keys := strings.Fields(attributes[c.Where.EventType])
	if c.Input != "transactionEvents" || !c.Where.Success || len(keys) == 0 || c.MaxPageSize < 1 || c.MaxPageSize > 100 || len(c.Fields) == 0 || len(c.Fields) > 16 {
		return errors.New("expected an approved successful transaction event, 1–16 fields and page size 1–100")
	}
	seen := map[string]bool{"height": true, "txhash": true, "txindex": true, "eventindex": true, "first": true, "after": true}
	for name, f := range c.Fields {
		ok := false
		for _, key := range keys {
			if key == f.Attribute && key != "authenticator" {
				ok = true
			}
		}
		if !fieldName.MatchString(name) || seen[strings.ToLower(name)] || !ok || f.Type != "String" {
			return fmt.Errorf("invalid field or disallowed attribute for %q", name)
		}
		seen[strings.ToLower(name)] = true
	}
	filters := map[string]bool{}
	for _, k := range c.Filters {
		if _, ok := c.Fields[k]; !ok || filters[k] {
			return fmt.Errorf("unknown or duplicate filter %q", k)
		}
		filters[k] = true
	}
	return nil
}

func (p *Project) Path() string { return p.path }
