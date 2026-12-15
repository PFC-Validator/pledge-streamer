package native

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

func TestPinned(t *testing.T) {
	dir := t.TempDir()
	if _, err := pinned("phoenix-1", dir); err == nil {
		t.Fatal("unknown chain")
	}
	for _, tc := range []struct {
		chain, server, port string
		h                   int64
	}{
		{ibc.Pledge2Chain, Server, "8873", ibc.Pledge2Height},
		{"provider", "provider-native", "8871", 20260101},
		{"osmo-test-5", "osmo-test-5-native", "8872", 83778783},
	} {
		p, err := pinned(tc.chain, dir)
		if err != nil || p.Height != tc.h || p.FeedPort != tc.port || p.Server != tc.server || len(p.Hash) != 64 {
			t.Fatal(p, err)
		}
		path := filepath.Join(dir, tc.chain+".json")
		hash := strings.Repeat("A", 64)
		pin := func(chain string, h int64, hash string) string {
			return fmt.Sprintf(`{"chain_id":%q,"height":%d,"hash":%q}`, chain, h, hash)
		}
		valid := pin(tc.chain, tc.h+1, hash)
		for _, body := range []string{pin("wrong", tc.h+1, hash), pin(tc.chain, tc.h, hash), pin(tc.chain, tc.h-1, p.Hash), pin(tc.chain, tc.h+1, "bad"), valid + "{}", valid} {
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			got, err := pinned(tc.chain, dir)
			ok := body == valid && tc.chain != ibc.Pledge2Chain
			if (err == nil) != ok || ok && (got.Height != tc.h+1 || got.Hash != hash) {
				t.Fatal(body, got, err)
			}
		}
	}
}
