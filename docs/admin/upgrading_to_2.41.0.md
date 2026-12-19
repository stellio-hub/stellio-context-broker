# Upgrading to 2.41.0

## `orderBy` on temporal queries

Temporal queries (`GET /ngsi-ld/v1/temporal/entities` and `POST /ngsi-ld/v1/temporal/entityOperations/query`) now
only accept an ordering on the entity `id` (`id`, `id;asc` or `id;desc`). Any other ordering is rejected with a 400
`BadRequestData` error. Before, it was accepted. See
[ETSI TS 104 175 V1.1.1, clause 11.3.3.4](https://www.etsi.org/deliver/etsi_ts/104100_104199/104175/01.01.01_60/ts_104175v010101p.pdf).
