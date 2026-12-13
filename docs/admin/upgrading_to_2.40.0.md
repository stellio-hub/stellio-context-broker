# Upgrading to 2.40.0

## Single notification when all the instances of an attribute are deleted

When all the instances of a multi-instance attribute are deleted in one request (Delete Attribute with
`deleteAll=true`, Purge Entities, or deletion of the entity with Delete Entity or Batch Delete Entities), Stellio now
sends a single notification per matching subscription. In this notification, the attribute is an Array with one
instance per deleted instance, each with its `value` (or `object`, `languageMap`, ...) set to `urn:ngsi-ld:null` and its
`datasetId` (none for the default instance), as specified in
[ETSI TS 104 175 V1.1.1, clause 10.5.7](https://www.etsi.org/deliver/etsi_ts/104100_104199/104175/01.01.01_60/ts_104175v010101p.pdf).
With `showChanges`, each instance carries its previous value.

Previous versions sent one notification per deleted instance, each holding a single instance. Subscribers that relied
on this behaviour have to handle an Array of deleted instances in the notification. A subscription restricted to some
`datasetId`s still only receives their instances, and a throttled subscription now receives the whole deletion
instead of only its first instance.

If you consume the internal entity events published by Stellio on the `cim.entity._CatchAll` Kafka topic, such a
deletion is now propagated as a single `ATTRIBUTE_DELETE` event, with a new `deleteAll` member set to `true`, no
`datasetId` and a `previousPayload` holding the list of the previous payloads of all the deleted instances. See
[the internal event model](architecture.md#internal-event-model).
