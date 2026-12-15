package gqlapi

import (
	"bytes"
	_ "embed"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
)

//go:embed index.html
var directoryHTML string

type apiRoute struct {
	Method, Path, Description, Href string
}
type apiSection struct {
	Title  string
	Routes []apiRoute
}

func generatorRoutes(primary bool) []apiRoute {
	routes := []apiRoute{
		{"GET", "/generators", "List configured generators, their versions and their latest outputs.", "/generators"},
		{"GET", "/generators/{name}/signals/latest", "Read the latest signal from one generator.", ""},
		{"GET", "/generators/{name}/signals/{height}", "Look up a frame in that generator’s recent history.", ""},
		{"GET", "/generators/{name}/signals/next?after={height}", "Wait for a frame after a given height. An empty 204 response means retry.", ""},
	}
	if primary {
		routes = append(routes,
			apiRoute{"GET", "/signals/latest", "Read the latest frame from the primary generator.", "/signals/latest"},
			apiRoute{"GET", "/signals/{height}", "Look up a primary frame by height.", ""},
			apiRoute{"GET", "/signals/next?after={height}", "Wait for the next primary frame. An empty 204 response means retry.", ""})
	}
	return routes
}

// StreamDirectory describes the standalone streamer's local endpoints.
func StreamDirectory(slug string, incarnation int, primary bool) http.Handler {
	sections := []apiSection{
		{"Committed blocks", []apiRoute{
			{"GET", "/v1/head", "Read the latest committed height and chain identity.", "/v1/head"},
			{"GET", "/v1/block/{height}", "Read one available block and its execution results.", ""},
		}},
		{"Signal generators", generatorRoutes(primary)},
		{"Service health", []apiRoute{
			{"GET", "/health", "Check reader health.", "/health"},
			{"GET", "/status.json", "Inspect reader progress and status.", "/status.json"},
			{"GET", "/metrics", "Read monitoring metrics in Prometheus format.", "/metrics"},
		}},
	}
	return renderDirectory(slug, incarnation, false, false, sections)
}

// Directory is for embedders serving archive queries and local streams together.
func Directory(slug string, incarnation int, signals, mempool, graphql bool) http.Handler {
	return EmbeddedDirectory(slug, incarnation, Features{Signals: signals, Primary: signals, Mempool: mempool, GraphQL: graphql})
}

// HistoricalDirectory lists only the routes on the trusted archive listener.
func HistoricalDirectory(slug string, incarnation int) http.Handler {
	return directory(slug, incarnation, Features{GraphQL: true, Summaries: true}, false)
}

// Features lists the routes mounted by an embedded host.
type Features struct {
	Signals, Primary, Mempool, GraphQL, Summaries bool
	Extra                                         []Route
}
type Route = apiRoute

func EmbeddedDirectory(slug string, incarnation int, f Features) http.Handler {
	return directory(slug, incarnation, f, true)
}

func directory(slug string, incarnation int, f Features, live bool) http.Handler {
	graphql := f.GraphQL
	prefix := fmt.Sprintf("/v1/%s/%d", url.PathEscape(slug), incarnation)
	sections := []apiSection{}
	if graphql {
		sections = append(sections, apiSection{"GraphQL", []apiRoute{
			{"POST", "/graphql", "Query accounts, transfers, transactions, contracts, governance, coverage and summaries.", "#console"},
			{"WS", "/graphql", "Subscribe to blocks, transactions, contract events and mempool arrivals with graphql-transport-ws.", "#console"},
		}})
	}
	if !live {
		sections[0].Routes = sections[0].Routes[:1]
	}
	sections = append(sections, apiSection{"Archive", []apiRoute{
		{"GET", "/v1/lanes", "List the available chains, incarnations and anchors.", "/v1/lanes"},
		{"GET", prefix + "/coverage", "Check which block ranges are stored for this incarnation.", prefix + "/coverage"},
		{"GET", prefix + "/blocks/{height}", "Read a block header, last commit and execution results.", ""},
		{"GET", prefix + "/transactions", "Browse recent transactions. Filter by address or height and pass the next cursor as before.", prefix + "/transactions?limit=10"},
		{"GET", prefix + "/transactions/{hash}", "Look up a transaction, its messages and result by 64-character hexadecimal hash.", ""},
		{"GET", prefix + "/transfers?address={address}", "List successful native transfers for an address.", ""},
		{"GET", prefix + "/transfer-totals?address={address}&direction=in", "Group exact amounts by denomination and month or counterparty.", ""},
		{"GET", prefix + "/contract-cohorts?contract={address}", "Report first successful direct senders by month.", ""},
	}}, apiSection{"Replay and streams", []apiRoute{
		{"GET", "/coverage", "Find the archive tip and gaps before replaying data.", "/coverage"},
		{"GET", "/entries?topic=transfers", "Page through transfers or contracts. Use from_height to start or after to resume. The state topic also requires a profile.", "/entries?topic=transfers&limit=1"},
		{"GET", "/subscribe?topic=contracts", "Stream newline-delimited JSON using the same topics and cursors as /entries. Resume from the next covered range after a gap.", ""},
	}})
	if f.Summaries {
		sections = append(sections, apiSection{"Module summaries", []apiRoute{
			{"GET", "/summaries?name={name}&version={version}", "Read ordered summary receipts for one registered module version. Resume with after and deduplicate by receipt_id.", ""},
		}})
	}
	var local []apiRoute
	if f.Signals {
		local = generatorRoutes(f.Primary)
	} else if f.Primary {
		local = generatorRoutes(true)[len(generatorRoutes(false)):]
	}
	local = append(local, f.Extra...)
	if f.Mempool {
		local = append(local, apiRoute{"GET", "/mempool/subscribe", "Watch tentative arrivals in the local mempool as newline-delimited JSON.", ""})
	}
	if len(local) > 0 {
		sections = append(sections, apiSection{"Local observations", local})
	} else if !live {
		sections = append(sections, apiSection{"Service health", []apiRoute{
			{"GET", "/healthz", "Check that the query service is running.", "/healthz"},
			{"GET", "/readyz", "Check read-only access to the configured archive and cursor.", "/readyz"},
			{"GET", "/metrics", "Inspect coverage, cursor and connection gauges in Prometheus format.", "/metrics"},
		}})
	}
	return renderDirectory(slug, incarnation, graphql, live, sections)
}

func renderDirectory(slug string, incarnation int, graphql, live bool, sections []apiSection) http.Handler {
	var page bytes.Buffer
	err := template.Must(template.New("directory").Parse(directoryHTML)).Execute(&page, struct {
		Slug          string
		Incarnation   int
		GraphQL, Live bool
		Sections      []apiSection
	}{slug, incarnation, graphql, live, sections})
	if err != nil {
		panic(err)
	} // immutable embedded template, evaluated once at startup
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self' ws://localhost:* ws://127.0.0.1:*; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		_, _ = w.Write(page.Bytes())
	})
}
