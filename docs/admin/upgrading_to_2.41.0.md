# Upgrading to 2.41.0

## `geometryProperty` without GeoJSON

The `geometryProperty` parameter of Retrieve Entity and Query Entities is now rejected with a 400 `BadRequestData` error
when the `Accept` header is not `application/geo+json`. Before, it was silently ignored. See
[ETSI TS 104 175 V1.1.1, clauses 10.4.2.4 and 10.4.3.4](https://www.etsi.org/deliver/etsi_ts/104100_104199/104175/01.01.01_60/ts_104175v010101p.pdf).
