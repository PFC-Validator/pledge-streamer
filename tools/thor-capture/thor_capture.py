"""Read-only THORChain Comet snapshots. Native observation time is RPC receipt."""
import base64
import hashlib
import http.client
import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("DATA", "/data"))
NODES = os.environ["NODES"].split()
ANCHOR = "2F3A8C19AC224EAA97A0B691954EB78163BF37D8B5D61491D9487FE5105C6F80"
lock = threading.Lock()
latest = {}
pending = {}
sources = {}
local = threading.local()


def stamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def put(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, separators=(",", ":")))
    tmp.replace(path)


def get(node, path, height=None):
    port = 1317 if height else 27147
    host = f"thornode.{node}.svc.cluster.local"
    if not hasattr(local, "clients"):
        local.clients = {}
    key = (host, port)
    if key not in local.clients:
        local.clients[key] = http.client.HTTPConnection(host, port, timeout=3)
    c = local.clients[key]
    headers = {"Grpc-Metadata-X-Cosmos-Block-Height": str(height)} if height else {}
    try:
        c.request("GET", path, headers=headers)
        r = c.getresponse()
        if r.status != 200 or (height and r.getheader("Grpc-Metadata-X-Cosmos-Block-Height") != str(height)):
            raise ValueError(f"{path}: HTTP {r.status} or wrong height")
        obj = json.loads(r.read(16 << 20))
        return obj if height else obj["result"]
    except Exception:
        local.clients.pop(key).close()
        raise


def digest(tx):
    return hashlib.sha256(base64.b64decode(tx, validate=True)).hexdigest().upper()


def journal(prefix, record):
    name = ROOT / (prefix + time.strftime("-%Y%m%d%H.jsonl", time.gmtime()))
    with name.open("a") as f:
        print(json.dumps(record, separators=(",", ":")), file=f)


def sample(node, delay):
    time.sleep(delay)
    stats = dict(ok=0, errors=0, truncated=0, empty=0, observations=0, gaps=0)
    check = 0
    last = 0
    known = set()
    while True:
        start = time.monotonic()
        try:
            if start >= check:
                # Follow the local parent-validated chain as RPCs prune old blocks.
                cursor = ROOT/"cursor.json"
                ref = json.loads(cursor.read_text()) if cursor.exists() else {}
                h, expected = 29216625, ANCHOR
                if ref.get("height", 0) > h:
                    h, expected = ref["height"], ref["hash"]
                anchor = get(node, f"/block?height={h}")
                if anchor["block_id"]["hash"] != expected:
                    raise ValueError("fork mismatch")
                check = start + 3600
            if stats["ok"] % 5 == 0:
                s = get(node, "/status")
                sync = s["sync_info"]
                age = time.time() - datetime.fromisoformat(sync["latest_block_time"].replace("Z", "+00:00")).timestamp()
                if s["node_info"]["network"] != "thorchain-1" or sync["catching_up"] or not -5 <= age <= 40:
                    raise ValueError("wrong network, syncing or stale")
                stats.update(height=int(sync["latest_block_height"]), peer=s["node_info"]["id"])
            data = get(node, "/unconfirmed_txs?limit=100")
            at = stamp()
            txs = {digest(t): t for t in data.get("txs") or []}
            total = int(data["total"])
            gap = round((time.monotonic()-last)*1000) if last else 0
            last = time.monotonic()
            new = sorted(txs.keys()-known)
            stats["ok"] += 1
            stats["empty"] += total == 0
            stats["gaps"] += gap > 2500
            stats["truncated"] += total > len(txs)
            stats["observations"] += len(new)
            stats.update(at=at, total=total, gap_ms=gap, error=None)
            with lock:
                raw = {h: txs[h] for h in new if h not in sources}
                journal(node, [at, total, len(txs), gap, new, raw])
                for h in new:
                    sources[h] = time.monotonic()
                latest[node] = (last, stats.copy())
                pending[node] = (last, txs)
            known = set(txs)
        except Exception as exc:
            stats["errors"] += 1
            stats["error"] = str(exc)[:150]
            with lock:
                latest[node] = (0, stats.copy())
                pending.pop(node, None)
            if stats["errors"] % 30 == 1:
                print(node, stats["error"], flush=True)
            time.sleep(2)
        time.sleep(max(0, 1-(time.monotonic()-start)))


def live():
    with lock:
        return {n: v for n, (t, v) in latest.items() if time.monotonic()-t < 4}


def start():
    for i, node in enumerate(NODES):
        threading.Thread(target=sample, args=(node, i/len(NODES)), daemon=True).start()
    threading.Thread(target=monitor, daemon=True).start()


def monitor():
    while True:
        with lock:
            for h in [h for h, t in sources.items() if time.monotonic()-t > 90]:
                del sources[h]
            state = {n: v for n, (_, v) in latest.items()}
        put(ROOT/"fleet.json", dict(at=stamp(), fresh=sorted(live()), nodes=state))
        for file in ROOT.glob("*-??????????.jsonl"):
            if time.time()-file.stat().st_mtime > 7*86400:
                file.unlink()
        time.sleep(5)


def block(node, h):
    b = get(node, f"/block?height={h}")
    header = b["block"]["header"]
    results = get(node, f"/block_results?height={h}")
    if header["chain_id"] != "thorchain-1" or int(header["height"]) != h or int(results["height"]) != h:
        raise ValueError("block mismatch")
    ids = [digest(t) for t in b["block"]["data"].get("txs") or []]
    events = []
    for txid, tx in zip(ids, results.get("txs_results") or [], strict=True):
        if not tx["code"]:
            events.extend((txid, e) for e in tx.get("events") or [])
    events.extend((None, e) for e in results.get("finalize_block_events") or [])
    swaps = []
    for txid, e in events:
        if e["type"] in ("swap", "limit_swap", "limit_swap_close", "limit_swap_mod"):
            swaps.append(dict({a["key"]: a["value"] for a in e["attributes"]},
                              event=e["type"], comet=txid))
    pools = get(node, f"/thorchain/pools?height={h}", h)
    mimir = get(node, f"/thorchain/mimir?height={h}", h)
    with lock:
        active = {k: v for k, (t, v) in pending.items() if time.monotonic()-t <= 1.6}
        flow = {k: v for n in sorted(active) for k, v in active[n].items()}
    for k in ids:
        flow.pop(k, None)
    return dict(height=h, time=header["time"], hash=b["block_id"]["hash"],
                parent=header["last_block_id"]["hash"], source=node, at=stamp(),
                coverage=sorted(active), swaps=swaps, committed=ids), pools, mimir, flow
