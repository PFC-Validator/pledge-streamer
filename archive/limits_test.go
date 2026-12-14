package archive

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestArchiveContractBeforeDatabase(t *testing.T) {
	api := archiveAPI{}.routes()
	const lane = "/v1/phoenix-1/1/"
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"POST", lane + "coverage", "", 405},
		{"GET", lane + "coverage", "x", 400},
		{"GET", lane + "coverage?limit=1", "", 400},
		{"GET", lane + "blocks/0", "", 400},
		{"GET", lane + "transactions/abcd", "", 400},
		{"GET", "/v1/pledge-1/2147483648/coverage", "", 400},
		{"GET", lane + "transactions?limit=10&limit=10", "", 400},
		{"GET", lane + "transactions?limit=201", "", 400},
		{"GET", lane + "transactions?before=2:2147483648", "", 400},
		{"GET", lane + "transactions?height=1.5", "", 400},
		{"GET", lane + "transactions?address=", "", 400},
		{"GET", lane + "transactions?address=" + strings.Repeat("a", 129), "", 400},
		{"GET", lane + "transactions?sort=time", "", 400},
		{"GET", lane + "transactions?" + strings.Repeat("a", 1024), "", 400},
	} {
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.status || w.Header().Get("X-Content-Type-Options") != "nosniff" || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("%s %s returned %d %v", tc.method, tc.path, w.Code, w.Header())
		}
	}
}

func TestReadCapacity(t *testing.T) {
	entered := make(chan struct{}, maxReads)
	release := make(chan struct{})
	defer close(release)
	handler := bounded(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if deadline, ok := r.Context().Deadline(); !ok || time.Until(deadline) > 5*time.Second {
			t.Error("request lacks deadline")
		}
		if r.URL.Path != "/healthz" {
			entered <- struct{}{}
			<-release
		}
	}))
	for range maxReads {
		go handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/v1/lanes", nil))
		<-entered
	}
	for path, want := range map[string]int{"/v1/lanes": 429, "/healthz": 200} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want {
			t.Errorf("%s returned %d", path, w.Code)
		}
	}
}

func TestSeparateCapacity(t *testing.T) {
	for _, path := range []string{"/readyz", "/v1/a/1/transfer-totals", "/v1/a/1/contract-cohorts"} {
		entered, release := make(chan struct{}), make(chan struct{})
		handler := bounded(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == path {
				select {
				case <-entered:
					t.Error("duplicate admitted")
					return
				default:
					close(entered)
				}
				<-release
			}
		}))
		go handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil))
		<-entered
		for target, want := range map[string]int{path: 429, "/v1/lanes": 200, "/healthz": 200} {
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest("GET", target, nil))
			if w.Code != want {
				t.Errorf("%s: got %d", target, w.Code)
			}
		}
		close(release)
	}
}
