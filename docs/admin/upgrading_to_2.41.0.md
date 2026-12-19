# Upgrading to 2.41.0

## `@context` in a GeoJSON FeatureCollection

When Query Entities returns a GeoJSON FeatureCollection with an `@context`, the `@context` is now given once, at the
top level of the FeatureCollection, and no longer in each Feature. See
[ETSI TS 104 175 V1.1.1, clause 5.3.3.3.2](https://www.etsi.org/deliver/etsi_ts/104100_104199/104175/01.01.01_60/ts_104175v010101p.pdf).
