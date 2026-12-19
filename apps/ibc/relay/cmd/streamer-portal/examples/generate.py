"""Generate example configurations only. No key material or network access."""
from pathlib import Path
import json

HERE = Path(__file__).resolve().parent
ADMIN = json.loads((HERE / "../../../examples/admin.json").read_text())
# prefix, symbol, decimal places, gas price per unit, fee ceiling in base units,
# observer port, proof RPC port, optional unsigned history listeners.
READERS = {
    "phoenix-1": ("terra", "LUNA", 6, "0.015", "90000", 8787, 8871, [8873, 8883]),
    "osmosis-1": ("osmo", "OSMO", 6, "0.03", "150000", 8791, 8871, [8883, 8893, 8903]),
    "injective-1": ("inj", "INJ", 18, "160000000", "800000000000000", 8791, 26657, [8903]),
    "secret-4": ("secret", "SCRT", 6, "0.1", "500000", 8871, 8871, [8873, 8893]),
}


def save(name, obj):
    (HERE / name).write_text(json.dumps(obj, indent=2) + "\n")


def generate():
    profiles = {n["ID"]: n for n in ADMIN["Networks"] if not n["Testnet"]}
    routes = [r for r in ADMIN["Routes"] if all(r[k]["chain"] in READERS for k in ("a", "b"))]
    if len(routes) != 6 or set(profiles) != set(READERS):
        raise ValueError("Review mainnet chains and channel pairs before generating")
    portal = {"environment": "mainnet", "history": "/history/observations.json",
              "chains": [], "routes": routes, "feeds": [], "recovery": {}}
    for chain, (prefix, symbol, decimals, price, cap, observer, rpc, races) in READERS.items():
        network = profiles[chain]
        private = f"https://reader-{chain}:8910"
        tls = f"/client/{chain}"
        portal["chains"].append(dict(id=chain, name=network["Name"], symbol=symbol, prefix=prefix,
                                     denom=network["Denom"], decimals=decimals, gasPrice=price,
                                     maxFee=cap, rest=network["REST"]))
        portal["feeds"].append(dict(chain=chain, slug=chain, name=network["Name"],
                                    mode=network["Mode"], tls=tls,
                                    observations=f"{private}/ibc/observations",
                                    races=[f"{private}/races/{n}" for n in races]))
        portal["recovery"][chain] = dict(rpc=private, prefix=prefix, tls=tls,
                                         previous=network["Mode"] == "ibc-only")
        save(f"bridge-{chain}.json", {"bridge": dict(chain=chain, rpc=f"http://127.0.0.1:{rpc}",
             observer=f"http://127.0.0.1:{observer}", tls="/identity", races=races)})
    save("mainnet.json", portal)


if __name__ == "__main__":
    generate()
