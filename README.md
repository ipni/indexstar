## Indexstar ⭐️

Indexstar is a load splitter for [storetheindex](https://github.com/ipni/storetheindex/).
Inbound requests to an indexstar can query multiple storetheindex nodes and return the union of discovered results.

### Usage

```bash
go run . --listen :8080 --backends http://localhost:8080,http://localhost:8081
```

### Advertisement status

`GET /sync/status/ad/<cid>` and `POST /sync/status/ad` ask every indexer in `--adStatusBackends`, each given by its ingest API URL, and return the best status: `indexed`, then `resyncing`, `pending`, `skipped`, `unknown` and, last, processed while frozen. `IndexedTime` is the earliest one. A frozen indexer processes advertisements without indexing their content, so its status is returned only when every indexer reports the same.

`StateFractions` gives the fraction of the indexers in each state, for example `{"indexed": 0.5, "pending": 0.5}`. An indexer that does not answer, or that rejects the CID while another accepts it, counts as `unknown`; the metric `indexstar_ad_status_backend_states_total` counts these as `unavailable` and `error`. The response is an error only when every indexer that answers rejects the CID.

List only indexers that you run and that finds also go to (`--backends`), so that an advertisement reported as indexed can be found. Leave out third-party indexers: the status is about your own service, and they may not have this API.

## Lead Maintainer

[Willscott](https://github.com/willscott)

## Contributing

Contributions are welcome! This repository is part of the IPFS project and therefore governed by our [contributing guidelines](https://github.com/ipfs/community/blob/master/CONTRIBUTING.md).

## License

[SPDX-License-Identifier: Apache-2.0 OR MIT](LICENSE.md)

