// Package privatehttp guards private listeners before dispatch, including upgrades.
package privatehttp

import (
	"net"
	"net/http"
	"strings"
)

// Guard accepts the configured authority. A wildcard bind trusts only the
// literal local destination address, never the name supplied by a caller.
func Guard(addr string, next http.Handler) http.Handler {
	host, port, err := net.SplitHostPort(addr)
	ip := net.ParseIP(host)
	wildcard := host == "" || ip.IsUnspecified()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		local, _ := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr)
		allowed, service := host, port
		if local != nil && (wildcard || port == "0") {
			literal, p, _ := net.SplitHostPort(local.String())
			if wildcard {
				allowed = literal
			}
			if port == "0" {
				service = p
			}
		}
		valid := strings.EqualFold(r.Host, net.JoinHostPort(allowed, service))
		if net.ParseIP(allowed).IsLoopback() {
			valid = valid || strings.EqualFold(r.Host, net.JoinHostPort("localhost", service))
		}
		if err != nil || allowed == "" || service == "" || !valid {
			http.Error(w, "unrecognized private host", http.StatusMisdirectedRequest)
			return
		}
		next.ServeHTTP(w, r)
	})
}
