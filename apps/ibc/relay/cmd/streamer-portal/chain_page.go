package main

import (
	"fmt"
	"html"
	"net/http"
	"strings"
)

// A normal path lets shared links identify the chain before JavaScript runs.
// Resolve only configured reader slugs. Never interpret a URL as an asset path.
func chainPages(mux *http.ServeMux, feeds []Feed, chains []WalletChain, env string, demo bool) error {
	index, err := assets.ReadFile("web/index.html")
	if err != nil {
		return err
	}
	names := map[string]string{}
	for _, ch := range chains {
		names[ch.ID] = ch.Name
	}
	pages := map[string]string{}
	if demo {
		env = "demo"
	}
	for _, f := range feeds {
		if f.Slug == "." || f.Slug == ".." {
			continue
		}
		label := names[f.Chain]
		if label == "" {
			label = f.Chain
		}
		title := html.EscapeString(label + " IBC performance · Streamer")
		desc := html.EscapeString("Compare Streamer and other relayers on " + label + " (" + env + "). Explore transfer share, acknowledgement times and channel coverage.")
		meta := fmt.Sprintf(`<title>%s</title>
    <meta property="og:title" content="%s">
    <meta name="description" content="%s">
    <meta property="og:description" content="%s">
    <meta name="twitter:card" content="summary">`, title, title, desc, desc)
		page := strings.Replace(string(index), "<title>ibc.pfc.zone · Streamer IBC</title>", meta, 1)
		pages[f.Slug] = strings.Replace(page, "<body>", `<body data-report="`+html.EscapeString(f.Chain)+`">`, 1)
	}
	mux.HandleFunc("GET /chains/{slug}", func(w http.ResponseWriter, r *http.Request) {
		page, ok := pages[r.PathValue("slug")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprint(w, page)
	})
	return nil
}
