# Upgrading to 2.41.0

## Permissions rework

The version bring a small rework on the permission mechanism in particular by adding the fine-grained actions: `create`,`update`, `delete`.
Previously  the `stellio-creator` right was the only way to get access to creation so some changes are needed
to make the `create` action work properly.

#### Removal of the stellio-creator roles default behavior
We removed the support of the `stellio-creator` role by default since it is no longer necessary. (`stellio-admin` did not change)
You can give the `stellio-creator` role its right back by creating the following global permission:
```json
{
  "type": "Permission",
  "target": { "types": "*" },
  "assignee": "stellio-creator",
  "action": "create"
}
```

#### Allowing access to entity creation

Permissions with the `write` or `admin` action now also allow entity creation. To preserve the previous `write`
behavior, run this SQL in the `stellio_search` database after the 2.40.0 database migrations complete. It converts
permissions whose only action is `write` to `read` and `update`.

```sql
UPDATE permission
SET action = ARRAY['read', 'update']::text[]
WHERE action = ARRAY['write']::text[];
```

#### Permanently deleting temporal data requires the `delete` action

Deleting a temporal attribute (`DELETE /temporal/entities/{entityId}/attrs/{attrId}`) or a temporal attribute instance
now requires the `delete` action instead of `update`, since the information is permanently lost.
A `write` permission no longer allows it.

#### Error on invalid permission attribute names
Permission no longer silently ignored invalid attribute names (in particular sending `type` instead of `types` previously passed without applying the permission on the targeted types).

#### Validation of the modified payload
Previous entity provision operations only checked if the user had the right to update the previously existing entity.
Now the new payload is also checked to make sure that a user don't create/modify an entity to a non permitted type or scope.

When an operation changes the types or the scopes of an entity (replace entity, merge entity, append or update
attributes, delete or permanently delete the scope, restore a deleted entity, and the corresponding batch operations),
the user must now have the `admin` right on the entity, since the types and scopes decide which permissions apply to it.
Each added scope also requires the `create` right through a permission covering the current types of the entity and
the added scope (and conversely for each added type). A permission targeting the entity id is not enough for this.
The `update` (or `write`) right is still enough for operations that leave the types and scopes unchanged.
Requests not complying with this rule are rejected with a 403 (Forbidden) error, without any modification.

 #### Specific access policy
When creating an entity with a [specific access policy](../user/authentication_and_authorization.md#specific-access-policy) you need to have the `manage-permission` right on this entity.
