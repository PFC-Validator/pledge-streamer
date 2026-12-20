package gqlapi

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"

	graphql "github.com/graph-gophers/graphql-go"
)

type projectPageInfo struct {
	HasNextPage bool
	EndCursor   *string
}
type projectCursor struct {
	Scope             string
	Height, Tx, Event int32
}

// Compile once at startup. graph-gophers supports exported function fields as
// resolvers. Only names validated by LoadProject reach the SDL and Go types.
func (p *Project) Compile() (*graphql.Schema, string, error) {
	definitions := `schema { query: Query }
type IndexStatus { fromHeight: Int!, throughHeight: Int!, archiveHeight: Int! }
type PageInfo { hasNextPage: Boolean!, endCursor: String }
`
	query := "type Query {\n  indexStatus: IndexStatus!\n"
	fields := []reflect.StructField{{Name: "IndexStatus", Type: reflect.TypeOf(p.status)}}
	handlers := []reflect.Value{reflect.ValueOf(p.status)}
	for _, c := range p.plan.Collections {
		fn, field, types := p.resolver(c)
		fields = append(fields, goField(c.Name, fn.Type()))
		handlers = append(handlers, fn)
		query += field
		definitions += types
	}
	root := reflect.New(reflect.StructOf(fields))
	for i, h := range handlers {
		root.Elem().Field(i).Set(h)
	}
	sdl := definitions + query + "}\n"
	schema, err := graphql.ParseSchema(sdl, root.Interface(), limits()...)
	return schema, sdl, err
}

func goField(name string, t reflect.Type) reflect.StructField {
	return reflect.StructField{Name: strings.ToUpper(name[:1]) + name[1:], Type: t}
}

type projectPosition struct {
	Height, TxIndex, EventIndex int32
	TxHash                      string
}
type projectResolver struct {
	project    *Project
	c          collection
	names      []string
	node, page reflect.Type
}

func (p *Project) resolver(c collection) (reflect.Value, string, string) {
	fields := reflect.VisibleFields(reflect.TypeFor[projectPosition]())
	names := c.names()
	types := "type " + c.Type + " { height: Int!, txIndex: Int!, eventIndex: Int!, txHash: String!"
	for _, name := range names {
		t := reflect.TypeFor[*string]()
		types += ", " + name + ": String"
		if c.Fields[name].Required {
			t = reflect.TypeFor[string]()
			types += "!"
		}
		fields = append(fields, goField(name, t))
	}
	types += " }\ntype " + c.Type + "Page { nodes: [" + c.Type + "!]!, pageInfo: PageInfo! }\n"
	node := reflect.StructOf(fields)
	page := reflect.StructOf([]reflect.StructField{goField("nodes", reflect.SliceOf(node)), goField("pageInfo", reflect.TypeFor[projectPageInfo]())})
	args := []reflect.StructField{goField("first", reflect.TypeFor[*int32]()), goField("after", reflect.TypeFor[*string]())}
	query := "  " + c.Name + "(first: Int, after: String"
	for _, name := range c.Filters {
		query += ", " + name + ": String"
		args = append(args, goField(name, reflect.TypeFor[*string]()))
	}
	query += "): " + c.Type + "Page!\n"
	ft := reflect.FuncOf([]reflect.Type{reflect.TypeFor[context.Context](), reflect.StructOf(args)}, []reflect.Type{page, reflect.TypeFor[error]()}, false)
	r := projectResolver{p, c, names, node, page}
	fn := reflect.MakeFunc(ft, func(in []reflect.Value) []reflect.Value {
		out := reflect.New(page).Elem()
		err := r.resolve(in[0].Interface().(context.Context), in[1], out)
		return []reflect.Value{out, reflect.ValueOf(&err).Elem()}
	})
	return fn, query, types
}

func (r projectResolver) resolve(ctx context.Context, args, out reflect.Value) error {
	limit := min(int32(25), r.c.MaxPageSize)
	if first := args.Field(0).Interface().(*int32); first != nil {
		limit = *first
	}
	if limit < 1 || limit > r.c.MaxPageSize {
		return errors.New("invalid page size")
	}
	filters := map[string]string{}
	for i, k := range r.c.Filters {
		if v := args.Field(2 + i).Interface().(*string); v != nil {
			if len(*v) > 512 || strings.ContainsRune(*v, 0) {
				return errors.New("invalid filter")
			}
			filters[k] = *v
		}
	}
	encoded, _ := json.Marshal(filters)
	scope := fmt.Sprintf("%x", sha256.Sum256([]byte(r.project.digest+":"+r.c.Name+":"+string(encoded))))
	var pos projectCursor
	if after := args.Field(1).Interface().(*string); after != nil {
		if len(*after) > 256 {
			return errors.New("invalid cursor")
		}
		raw, err := base64.RawURLEncoding.DecodeString(*after)
		if err != nil || json.Unmarshal(raw, &pos) != nil || pos.Scope != scope || pos.Height < r.project.plan.Source.FromHeight || pos.Tx < 0 || pos.Event < 0 {
			return errors.New("invalid cursor")
		}
	}
	// Descending append-only order keeps newly indexed heights out of subsequent pages.
	pos.Scope = scope
	sql := `SELECT height,tx_index,event_index,tx_hash,fields FROM project_events
 WHERE digest=$1 AND collection=$2 AND fields @> $3::jsonb`
	params := []any{r.project.digest, r.c.Name, encoded, limit + 1}
	if pos.Height != 0 {
		sql += " AND (height,tx_index,event_index)<($5,$6,$7)"
		params = append(params, pos.Height, pos.Tx, pos.Event)
	}
	rows, err := readPage(ctx, r.project.index, sql+" ORDER BY height DESC,tx_index DESC,event_index DESC LIMIT $4", params...)
	if err != nil {
		return errArchive
	}
	defer rows.Close()
	nodes := reflect.MakeSlice(reflect.SliceOf(r.node), 0, int(limit))
	var info projectPageInfo
	for rows.Next() {
		if err := chargeRead(ctx, rows); err != nil {
			return err
		}
		if nodes.Len() == int(limit) {
			info.HasNextPage = true
			break
		}
		var record projectPosition
		var data map[string]string
		if err := rows.Scan(&record.Height, &record.TxIndex, &record.EventIndex, &record.TxHash, &data); err != nil {
			return errArchive
		}
		pos.Height, pos.Tx, pos.Event = record.Height, record.TxIndex, record.EventIndex
		node := reflect.New(r.node).Elem()
		base := reflect.ValueOf(record)
		for i := 0; i < base.NumField(); i++ {
			node.Field(i).Set(base.Field(i))
		}
		for i, k := range r.names {
			value, ok := data[k]
			field := node.Field(base.NumField() + i)
			if r.c.Fields[k].Required {
				if !ok {
					return errArchive
				}
				field.SetString(value)
			} else if ok {
				field.Set(reflect.ValueOf(&value))
			}
		}
		nodes = reflect.Append(nodes, node)
	}
	if rows.Err() != nil {
		return errArchive
	}
	if nodes.Len() > 0 {
		raw, _ := json.Marshal(pos)
		next := base64.RawURLEncoding.EncodeToString(raw)
		info.EndCursor = &next
	}
	out.Field(0).Set(nodes)
	out.Field(1).Set(reflect.ValueOf(info))
	return nil
}
