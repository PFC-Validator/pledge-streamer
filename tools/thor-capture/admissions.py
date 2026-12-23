"""Observer for a validator's accepted-tx hash stream. Never forwards transactions."""
import datetime
import http.client
import json
import re
import time
from pathlib import Path


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="microseconds")


def watch(node, state, root=Path("/audit")):
    session = last = None
    while True:
        c = http.client.HTTPConnection("thor-admissions."+node+".svc.cluster.local", 8824, timeout=30)
        try:
            c.request("GET", "/admissions")
            resp = c.getresponse()
            if resp.status != 200:
                raise ValueError("wrong response")
            while True:
                line = resp.readline(4096)
                at = now()
                if not line or not line.endswith(b"\n"):
                    raise ValueError("stream closed or oversized")
                row = json.loads(line)
                if row.get("source") != "comet-post-addtx":
                    raise ValueError("wrong source")
                seq = int(row.get("sequence", 0))
                stamp = row["observed_at"]
                if not datetime.datetime.fromisoformat(stamp).tzinfo or not row["session"]:
                    raise ValueError("missing timestamp or session")
                if row["session"] != session:
                    session, last = row["session"], None
                state.update(connected=True, heartbeat_at=at, session=session,
                             ingress_dropped=int(row.get("ingress_dropped", 0)))
                if row.get("heartbeat"):
                    continue
                if row.get("tentative") is not True or not re.fullmatch("[A-Fa-f0-9]{64}", row["hash"]):
                    raise ValueError("unexpected event")
                if last is not None:
                    if seq <= last:
                        continue
                    state["missing"] += seq-last-1
                item = dict(node=node, hash=row["hash"].upper(), observed_at=stamp, received_at=at,
                            height=int(row["height"]), sequence=seq, session=session,
                            ingress_dropped=state["ingress_dropped"])
                with (root/(node+"-"+at[:10]+".jsonl")).open("a") as stream:
                    print(json.dumps(item, separators=(",", ":")), file=stream)
                last = seq
                state.update(last_at=stamp, observations=state["observations"]+1)
                if seq % 100 == 0:
                    for path in root.glob(node+"-????-??-??.jsonl"):
                        if time.time()-path.stat().st_mtime > 8*86400:
                            path.unlink()
        except (ValueError, TypeError, KeyError, OSError, http.client.HTTPException) as exc:
            state.update(connected=False, gaps=state["gaps"]+1)
            print("admission gap", node, type(exc).__name__, flush=True)
        finally:
            c.close()
        time.sleep(15)
