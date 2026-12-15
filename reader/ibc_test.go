package reader

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

func TestIBCIsOptionalAndIgnoresReplay(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		c := config()
		if enabled {
			c.IBCRoutes = []ibc.Route{{A: ibc.End{Chain: "demo-1", Channel: "channel-1"}, B: ibc.End{Chain: "other", Channel: "channel-2"}}}
		}
		n, err := New(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close()
		for i := int64(1); i <= 2; i++ {
			block, res := pair(i, i-1)
			if err := n.Commit(i, block, res, i == 2); err != nil {
				t.Fatal(err)
			}
		}
		w := httptest.NewRecorder()
		n.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/ibc/observations", nil))
		if !enabled && w.Code != 404 || enabled && (w.Code != 200 || !strings.Contains(w.Body.String(), `"height":2`) || strings.Contains(w.Body.String(), `"height":1`)) {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}
