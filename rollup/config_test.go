package rollup

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestManifestStrictAndVersioned(t *testing.T) {
	module := fmt.Sprintf(`{"name":"count","version":1,"start_height":9,"path":"count.wasm","sha256":"%s"}`, strings.Repeat("a", 64))
	ok := `{"schema":1,"modules":[` + module + `]}`
	path := filepath.Join(t.TempDir(), "modules.json")
	read := func(raw string) ([]Module, error) {
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}
	got, err := read(ok)
	if err != nil || len(got) != 1 || got[0].Path != filepath.Join(filepath.Dir(path), "count.wasm") {
		t.Fatal(got, err)
	}
	for _, bad := range []string{
		ok + "{}", `{"schema":1,"modules":[]}`, strings.Replace(ok, `"schema":1`, `"schema":2`, 1),
		strings.Replace(ok, `"schema":1`, `"schema":1,"schema":1`, 1),
		strings.Replace(ok, module, module+","+module, 1),
		strings.Replace(ok, "count.wasm", "../count.wasm", 1),
		strings.Replace(ok, "sha256", "SHA256", 1),
		strings.Replace(ok, `"start_height":9`, `"start_height":0`, 1),
		strings.Replace(ok, `"version":1`, `"version":-1`, 1),
		strings.Replace(ok, `"name":`, `"execute":{},"name":`, 1),
		strings.Replace(ok, `"path":`, `"store_profile":null,"path":`, 1),
		strings.Replace(ok, `"path":`, `"store_profile":"bank","path":`, 1),
		strings.Replace(ok, strings.Repeat("a", 64), "abc", 1),
	} {
		if _, err := read(bad); err == nil {
			t.Fatal("accepted invalid manifest", bad)
		}
	}
}

func TestDecisionAndDigest(t *testing.T) {
	for _, bad := range []string{
		`{}`, `null`, `{"state":1,"state":2}`, `{"state":{"x":1,"x":2}}`, `{"state":1,"execute":{}}`,
		`{"State":{}}`, `{"state":0,"summary":null}`, `{"state":0,"summary":[]}`, `{"state":0}{}`,
		`{"state":0,"summary":{"a":"` + strings.Repeat("x", maxSummary) + `"}}`,
	} {
		if _, _, err := decision([]byte(bad)); err == nil {
			t.Fatal("accepted invalid output")
		}
	}
	state, summary, err := decision([]byte(`{"state":null,"summary":{}}`))
	if err != nil || string(state) != "null" || string(summary) != "{}" {
		t.Fatal(err, string(state), string(summary))
	}
	in := input{Schema: 1, Lane: "pledge-1", ChainID: "pledgeway-rehearsal-1", Incarnation: 1, Name: "x", Version: 1, CodeSHA256: "abc", FromHeight: 1, Height: 2, BlockHash: "def"}
	digest := extend(extend("", []byte("one")), []byte("two"))
	if digest == extend(extend("", []byte("other")), []byte("two")) {
		t.Fatal("first input lost")
	}
	base := receiptID(in, digest)
	if base != receiptID(in, digest) || base == receiptID(in, "changed") {
		t.Fatal("unstable receipt")
	}
	for _, change := range []func(*input){
		func(i *input) { i.Lane = "pledge-2" }, func(i *input) { i.Incarnation++ }, func(i *input) { i.Name = "other" },
		func(i *input) { i.Version++ }, func(i *input) { i.CodeSHA256 = "other" }, func(i *input) { i.BlockHash = "other" },
		func(i *input) { i.FromHeight++ }, func(i *input) { i.Height++ },
	} {
		copy := in
		change(&copy)
		if receiptID(copy, digest) == base {
			b, _ := json.Marshal(copy)
			t.Fatal(string(b))
		}
	}
}
