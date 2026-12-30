# Upgrading to 2.41.0

## Linked Entity retrieval

When retrieving or querying entities with `join`, a Linked Entity already encountered while walking the entity
graph is no longer returned a second time (ETSI TS 104 175, clause 7.7.4). This applies to:

- a Linked Entity reached again through a cycle or at a deeper level,
- an entity returned by Query Entities that is also the target of a Relationship of another returned entity,
- the entities listed in the `containedBy` parameter, which is now applied.

In the flat representation, such an entity is not appended to the response again. In the inline representation, the
Relationship targeting it has no `entity` sub-property.
