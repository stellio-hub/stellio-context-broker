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

## Empty identifiers in the request path

A request whose path contains an empty segment, such as `/ngsi-ld/v1/entities//attrs` (empty entity id), is now
rejected with a 400 `BadRequestData` error. Before, the empty segment could be merged and the request routed to
another resource.

An empty last segment targets the parent resource instead: for instance, `DELETE
/ngsi-ld/v1/temporal/entities/{entityId}/attrs/` (empty attribute id) now answers 405, like `PUT` or `PATCH` on
`/ngsi-ld/v1/entities/`. Every 405 response now carries an `Allow` header listing the supported methods, as specified
in [ETSI TS 104 176 V1.1.1, clause 6.3.2](https://www.etsi.org/deliver/etsi_ts/104100_104199/104176/01.01.01_60/ts_104176v010101p.pdf).

## Harmonisation of temporal pagination

Stellio aligns temporal pagination with NGSI-LD HTTP binding and with the entity pagination. Both
return `200 OK` for successful pages and use the `Link` header to point to available pages. Entity pagination
uses `next` and `prev` links with `limit` and `offset`. Temporal pagination uses `intervalafter` and
`intervalbefore` links with `offsetN` to page through the instances of each attribute.
[ETSI TS 104 176 V1.1.1, clauses 6.4.7.2 and 6.4.7.3](https://www.etsi.org/deliver/etsi_ts/104100_104199/104176/01.01.01_60/ts_104176v010101p.pdf#page=29)

Clients that used `206 Partial Content` and `Content-Range` for temporal pagination should now follow the temporal
links in the `Link` header. See [Consume temporal data](../user/API_walkthrough.md#consume-temporal-data).

A `firstN` or `lastN` above `application.pagination.temporal-limit-max` returns `403 TooManyResults`.

### Order of temporal instances with `lastN`

With `lastN`, the instances of each attribute are now returned from the most recent to the oldest.
They were previously returned in ascending order. There is no changes without lastN.

### Default temporal page size

`application.pagination.temporal-limit-default` takes precedence over the legacy `application.pagination.temporal-limit`.
Existing deployments can keep their configured page size when upgrading.

If you use the Docker Compose from this repository file, change `APPLICATION_PAGINATION_TEMPORAL_LIMIT` in `.env` to `APPLICATION_PAGINATION_TEMPORAL_LIMIT_DEFAULT`.

If you configure the Stellio process environment directly, use `APPLICATION_PAGINATION_TEMPORAL_LIMIT_DEFAULT`.

See [Temporal pagination configuration](misc_configuration_tips.md#temporal-pagination).
