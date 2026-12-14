package privatehttp

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAuthority(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) })
	for _, tc := range []struct {
		addr, host string
		want       int
	}{
		{"127.0.0.1:8787", "127.0.0.1:8787", 204},
		{"127.0.0.1:8787", "localhost:8787", 204},
		{"[::1]:8798", "[::1]:8798", 204},
		{"127.0.0.1:8787", "localhost:8798", 421},
		{"127.0.0.1:8787", "other.example:8787", 421},
		{":8787", "other.example:8787", 421},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.Host = tc.host
		w := httptest.NewRecorder()
		Guard(tc.addr, next).ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("%+v got %d", tc, w.Code)
		}
	}
}
