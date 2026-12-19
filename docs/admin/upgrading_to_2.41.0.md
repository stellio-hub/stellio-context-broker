# Upgrading to 2.41.0

## Errors of a Purge Entities by ids

When a Purge Entities that names the entities to purge (`id` parameter) fails, locally or on a Context Source, the
207 response now has one error per requested entity id, instead of a single error with `urn:ngsi-ld:*`. See
[ETSI TS 104 175 V1.1.1, clause 5.2.6.8.2](https://www.etsi.org/deliver/etsi_ts/104100_104199/104175/01.01.01_60/ts_104175v010101p.pdf).
