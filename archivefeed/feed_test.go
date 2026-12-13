package archivefeed

import "testing"

func TestSourceOrigin(t *testing.T) {
	for _, raw := range []string{"http://127.0.0.1:8798", "http://[::1]:8798", "https://reader.example.org"} {
		if _, err := Origin(raw); err != nil {
			t.Fatal(raw, err)
		}
	}
	for _, raw := range []string{"", "http://reader.example.org:8798", "https://example.org/other", "https://reader@example.org", "https://example.org?x", "http://127.0.0.1"} {
		if _, err := Origin(raw); err == nil {
			t.Fatal("unexpected source", raw)
		}
	}
}
