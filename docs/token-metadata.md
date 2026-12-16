# Token metadata for explorers

Use the explorer's bundled registry first. For an unlisted asset, query the complete bank denom (including the IBC hash or factory issuer) or the raw CW20 contract address. Supply exactly one argument per lookup.

```graphql
query Tokens($denom: String!, $contract: String!) {
  bank: tokenMetadata(denom: $denom) {
    symbol name decimals source symbolSource nameSource decimalsSource height blockHash
  }
  cw: tokenMetadata(cw20: $contract) {
    symbol name decimals source symbolSource nameSource decimalsSource height blockHash
  }
}
```

Keys are exact and case-sensitive. An unobserved asset or disabled catalog returns null. Invalid arguments produce a GraphQL error. Each unknown field and its provenance are null. Preserve zero decimals as zero. Never use a default display precision or match different bridges on ticker alone. Treat labels as untrusted text. The operation budget permits at most 16 root fields, including aliases.

## Produce a catalog

The optional capture command reads a trusted HTTPS LCD at one committed height. The example plan supplies two independently curated symbol labels keyed by full denom. Their bank labels are paths. Their display precision comes from the Astroport native coin registry. That registry is the coin_registry_address from the Phoenix Astroport factory terra14x9fr055x5hvr48hzy2t4q7kvjvfttsvxusa4xsdcy702mnzsvuqprer8r at the sample height.

```sh
go run ./cmd/token-snapshot -lcd https://terra-api.polkachu.com \
  -plan examples/token-metadata/phoenix.json > tokens.next.json &&
  mv tokens.next.json tokens.json
```

Use an operator-controlled LCD in production. Specify `-height H` for an exact retained height. Otherwise the tool pins the latest block before any token lookup. Every metadata response must confirm that height. It performs at most three requests per second and rejects redirects, mismatched denoms, conflicting heights and incomplete captures. Supply a plan for each chain, slug and incarnation. The limits are 4,096 entries and 4 MiB. The optional coinRegistry field requires an Astroport-compatible native_token query returning an integer. Bank precision requires an exact matching display unit or a registry result. The only CW20 query is token_info.

At Phoenix height 24,225,473 the [example snapshot](../examples/token-metadata/phoenix-24225473.json) returned FUEL (6), WBTC (8) and the contract's own uLP (6) with name IBC/-IBC/-LP. The label uLP alone cannot identify the pair's underlying assets. The example is a test fixture and is never loaded automatically.

## Serve the result

After the block is indexed, mount the verified JSON file read-only and set PLEDGE_TOKEN_SNAPSHOT to its path on archive-api. The service reads it once at startup. Restart with a newly validated file to refresh it. A configured snapshot must match the archive's chain ID, slug, incarnation, height and block hash or startup fails. Remove the setting to disable this optional projection. Embedded callers can pass Options.TokenSnapshot to gqlapi.NewWithOptions. There is no new database migration.

The source field is `snapshot`. Field sources identify operator labels, bank metadata, cw20.token_info or astroport followed by its registry address. The height and block hash identify the observation. They do not prove the issuer's identity, establish the token's creation height or independently authenticate LCD responses.

## State boundaries

The embedded reader can query the chain application in process at a retained height. A standalone archive has events, configured store changes and selected observations. A smart query may need contract code, multiple stores and other contracts. A log of events alone cannot replay that execution. This resolver only reads an in-memory index. It never issues network requests from user input. A future embedded collector can produce the same catalog from pinned application reads. Keep any general node-backed smart-query endpoint separate, with explicit supported contracts and messages, query gas and concurrency limits, response bounds and verified query heights.
