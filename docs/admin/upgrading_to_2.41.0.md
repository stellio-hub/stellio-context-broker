# Upgrading to 2.41.0

## Deleted scope in the temporal representation

A deleted scope is now recorded with the NGSI-LD Null (`urn:ngsi-ld:null`) as value, and rendered that way in the
temporal representation of an entity, instead of an empty array. A database migration converts the scope deletions
recorded before the upgrade. See
[ETSI TS 104 175 V1.1.1, clause 5.2.7](https://www.etsi.org/deliver/etsi_ts/104100_104199/104175/01.01.01_60/ts_104175v010101p.pdf).
