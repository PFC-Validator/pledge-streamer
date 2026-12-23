"""Patch the pinned, non-voting Comet host in a disposable source tree."""
from pathlib import Path
import shutil
import sys

source = Path(__file__).resolve().parent
host = Path(sys.argv[1]) / 'chain/thorchain/abci'
main = host/'main.go'
old = main.read_text()
new = old.replace('\t"github.com/cometbft/cometbft/p2p"\n','').replace('\t"github.com/cometbft/cometbft/crypto/ed25519"\n','').replace('key := &p2p.NodeKey{PrivKey: ed25519.GenPrivKey()}', '''key, err := observerKey(conf.RootDir, os.Getenv("THOR_READER_NODE_KEY"))
	if err != nil {
		return nil, err
	}''')
assert new != old and 'observerKey(' in new
main.write_text(new)
for path in source.glob('*.go.in'):
    shutil.copyfile(path,host/path.stem)
