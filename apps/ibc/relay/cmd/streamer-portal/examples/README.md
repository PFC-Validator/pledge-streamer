# Running Streamer Portal

Run these commands from `apps/ibc/relay/cmd/streamer-portal` with Docker Compose v2 and BuildKit. The container serves HTTP on port 8080. Both Compose examples publish only [the host loopback address](http://127.0.0.1:8908).

## Try the demo

```sh
docker compose -p streamer-portal-demo up --build -d
curl --fail --retry 5 --retry-all-errors http://127.0.0.1:8908/healthz
curl --fail http://127.0.0.1:8908/api/config
```

The demo uses synthetic observations, with no readers or wallet signing. Stop it with `docker compose -p streamer-portal-demo down` before running another instance on this port.

### Build with a warm local cache

The default Dockerfile target builds from the repository root. To use cached Go dependencies and a cached distroless runtime, build the Linux executable locally and pass a directory containing only that file to BuildKit. Match GOARCH to your Docker host.

```sh
build_dir=$(mktemp -d)
arch=$(go env GOARCH)
GOWORK=off GOPROXY=off CGO_ENABLED=0 GOOS=linux GOARCH="$arch" \
  go build -mod=readonly -trimpath -o "$build_dir/streamer-portal" .
docker buildx build --load --platform "linux/$arch" --target prebuilt \
  -f "$PWD/Dockerfile" -t streamer-portal:local "$build_dir"
docker compose -p streamer-portal-demo up --no-build -d
```

## Connect four existing mainnet readers

`compose.production.yaml` runs one portal and four private mTLS bridges on one Docker host. Each bridge shares the existing reader's network namespace and reads its loopback services. The portal connects to the bridges over a private network. Only the portal needs to sit behind a public HTTPS reverse proxy. Use the same reviewed image for all five processes. For deployment across hosts, place one bridge beside each reader, update its private DNS name in both feed and recovery URLs and issue matching certificates.

| Reader container | Observation port | Proof RPC port | Optional race history ports |
| --- | ---: | ---: | --- |
| reader-phoenix-1 | 8787 | 8871 | 8873, 8883 |
| reader-osmosis-1 | 8791 | 8871 | 8883, 8893, 8903 |
| reader-injective-1 | 8791 | 26657 | 8903 |
| reader-secret-4 | 8871 | 8871 | 8873, 8893 |

1. Check each reader's chain ID and genesis against the intended network. Confirm the listener ports above, including that `/ibc/observations` reports the correct chain. Race history requires local relay listeners serving `GET /races`. Remove absent listeners from both the bridge's `races` list and the corresponding portal feed's `/races/<port>` URLs. A channel in the profile does not guarantee a competing local relayer.
2. Attach the four named readers to an isolated Docker network called `streamer-portal-readers`. For example, create it with `docker network create --internal streamer-portal-readers` and attach each existing reader using `docker network connect streamer-portal-readers reader-phoenix-1` with the appropriate name. Restrict TCP 8910 to the portal on every reader interface. Keep reader APIs and relay listeners private. Recreate the matching bridge whenever its reader container is replaced.
3. Generate the templates and copy them **once** into a fresh directory outside the checkout. Set `PORTAL_HOME` to an absolute host path. The generator reads [the admin example](../../../examples/admin.json) and overwrites the five checked-in JSON examples. Python 3 requires no extra packages.

```sh
python3 examples/generate.py
export PORTAL_HOME=/srv/streamer-portal
mkdir -p "$PORTAL_HOME/profiles" "$PORTAL_HOME/history"
cp examples/*.json "$PORTAL_HOME/profiles/"
```

4. Review `profiles/mainnet.json` and each `profiles/bridge-*.json`. Verify all six unordered channel pairs on both ends before enabling transactions. The pairs cover Phoenix, Secret, Osmosis and Injective. Confirm that the public HTTPS REST services support browser CORS and the correct network. Replace illustrative `gasPrice` and `maxFee` values with current chain settings in base units per gas and base units per transaction respectively. Funding is optional. To enable it, add a verified public `feeAddress` for that chain. Never place wallet keys, seeds or operator signing credentials in this deployment.
5. Provision a dedicated trust authority per reader. For each chain ID, install the portal's client identity in `$PORTAL_HOME/client/<chain-id>/` and the bridge's server identity in `$PORTAL_HOME/server/<chain-id>/`. Each directory contains PEM files `ca.crt`, `tls.crt` and `tls.key`. Use separate clientAuth and serverAuth certificates with a DNS SAN matching the reader container name on each server certificate. Keep CA signing keys off the host. Grant UID 65532 access to read its profiles and identities and write the history directory. Restrict private keys to the intended process. Recreate services after certificate or configuration changes.
6. Build the image using `docker compose build portal` or the prebuilt recipe above. Validate the production configuration and start it after the existing readers are running.

```sh
docker compose -f compose.production.yaml -p streamer-portal-live config --quiet
docker compose -f compose.production.yaml -p streamer-portal-live up -d
curl --fail --retry 5 --retry-all-errors http://127.0.0.1:8908/healthz
curl --fail http://127.0.0.1:8908/api/config
curl --fail http://127.0.0.1:8908/metrics
```

Expect HTTP 204 from the health check. Inspect the UI for freshness and missing feeds separately. The public config should report mainnet, demo disabled, and three destinations per chain. Review bridge logs if the UI reports gaps. Serve the portal through HTTPS with request limits on recovery, and restrict Prometheus scraping to trusted clients. Users review and sign transactions in their own wallet.
