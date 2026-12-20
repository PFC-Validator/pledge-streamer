"""Print passive channel labels from a local Cosmos Chain Registry checkout.

Usage: python3 registry.py /path/to/chain-registry profile.json > new-profile.json
Use a reviewed revision. Data adapted from https://github.com/cosmos/chain-registry
under https://creativecommons.org/licenses/by/4.0/. No wallet routes are added.
"""
import json
import re
import sys
from pathlib import Path

profile = json.loads(Path(sys.argv[2]).read_text())
readers = {f["chain"]: f.get("slug") or f["chain"] for f in profile["feeds"]}
labels = {}
for path in sorted((Path(sys.argv[1]) / "_IBC").glob("*.json")):
    info = json.loads(path.read_text())
    for near, far in (("chain_1", "chain_2"), ("chain_2", "chain_1")):
        local = info[near].get("chain_id")
        remote = info[far].get("chain_id")
        if local not in readers or not remote or remote == local:
            continue
        if not re.fullmatch(r"[a-zA-Z0-9._-]{1,64}", remote):
            continue
        for row in info["channels"]:
            a, b = row[near], row[far]
            if not all(re.fullmatch(r"channel-(0|[1-9][0-9]{0,19})", x["channel_id"]) for x in (a,b)):
                continue
            label = dict(local=readers[local], channel=a["channel_id"], remote=remote,
                         remote_channel=b["channel_id"], name=info[far]["chain_name"].capitalize())
            for key, end in (("port", a), ("remote_port", b)):
                if end["port_id"] != "transfer":
                    label[key] = end["port_id"]
            k = local, a["channel_id"], a["port_id"]
            if k in labels and labels[k] != label:
                print("Omitting ambiguous label", k, file=sys.stderr)
                labels[k] = None
            else:
                labels[k] = label
profile["counterparties"] = [labels[k] for k in sorted(labels) if labels[k]]
print(json.dumps(profile,indent=2,ensure_ascii=False))
