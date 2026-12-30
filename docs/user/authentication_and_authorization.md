# Authentication and authorization
> **Warning:** This page is specific to Stellio instances that are configured with authentication (see [Authentication integration](../admin/authentication_integration.md)).

## Authenticate

Stellio authentication works with [JWT token](https://www.jwt.io/) and [OAuth2.0](https://oauth.net/2/).
When sending a request, you need to provide an Authorization header with your access token:

```shell
http http://localhost:8080/ngsi-ld/v1/entities/urn:ngsi-ld:BeeHive:01 \
Link:$CONTEXT_LINK \
Authorization:Bearer my.token
```
The way to get your access token may depend on your identity provider, but we made two examples for Keycloak:

- [client credentials with Python](https://colab.research.google.com/drive/1r9AlqSAb2qr72e-FfyKxgZDbHPIAQVFp?usp=sharing) (need a client-id and client-secret)
- [username/password with Postman](https://www.postman.com/stellio-doc/workspace/stellio/api/52d19e25-79fe-41a0-9646-4e30cc8ab2ab?action=share&creator=34896864) (need a client-id, a username and a password)

## Manage access rights
### Introduction

The described operations comply with the rules of [TS 104 176 §6.2.4](https://ngsild.org/ts104176/html/index.html#6.2.4) of the NGSI-LD specification, with the exception that the [EGM's compound authorization context](https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization-compound.jsonld) is considered the default context.

#### Terminology

- `subject`: an entity that is authenticated and can access Stellio. It can be a physical user or a client with a service account enabled.

### Admin role

Stellio defines the `stellio-admin` role. If a subject has this role, they are considered a global administrator and can perform any operation on the broker.
When non `stellio-admin` subjects need to perform operations on the broker, an administrator must first grant them the necessary permissions.


### Endpoints for permission management

Stellio exposes endpoints that help in managing permissions inside the context broker. ([postman example](https://www.postman.com/stellio-doc/workspace/stellio/api/52d19e25-79fe-41a0-9646-4e30cc8ab2ab?action=share&creator=34896864))

The permissions are represented by a `Permission` data type.

#### Permission data type

```json
{
  "id" : "urn:permission:uuid",
  "type" : "Permission",
  "title": "Building data access",
  "description": "Allows the assignee to read and update the building entity.",
  "target" : {
    "id" : "my:entity:id",
    "types" : ["CompactedType1", "CompactedType2"],
    "scopes" :  "my/scope"
  },
  "assignee" : "subjectID", 
  "assigner": "subjectID",
  "action": ["read", "update"],
  "@context": "https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization-compound.jsonld"
}
```

The properties are based on [ODRL Permission class](https://www.w3.org/TR/odrl-model/#permission) 
except for the target dataType which is specific to this implementation.

The following properties are used:

- `id`: a unique identifier of the permission (should be a URI)
- `type`: should always be "Permission"
- `title`: optional field with no specific mechanism
- `description`: optional field with no specific mechanism
- `target`:
    - `id`:
        - id of an existing entity
        - the permission gives right to the entity with the specified id  
        - can only be specified if `types` and `scopes` are null
    - `types`:
        - a type or a list of types
        - the permission gives right to entities having at least one of the specified types.
        - if null, the permission is considered to be for every type
        - `"*"` targets every type; when used without `scopes`, it gives a global permission covering every entity
          of the tenant (it cannot be combined with other types)
        - can only be specified if `id` is null
    - `scopes`:
        - a scope or a list of scopes
        - the permission gives right to entities having at least one of the specified scopes.
        - if null, the permission is considered to be for every scope
        - you can specify `@none` to target the entities with no scope
        - can only be specified if `id` is null
- `assignee`: a string representing what the permission is applied to. It can be:
    - the id of the subject
    - a claim from the subject JWT (ex: `my-role`)
    - `urn:ngsi-ld:Subject:authenticated` meaning the permission applies to any authenticated subject
    - `urn:ngsi-ld:Subject:public` meaning the permission give public access to the target. (only allowed if `application.authentication.allow-public-permission` is set to true)
- `assigner`: id of the creator
- `action`: Action or Action[], The supported actions are:
    - `read` for retrieving and querying entities and their temporal representations
    - `create` for creating entities, including their initial attributes
    - `update` for modifying entities, including adding, changing, or removing their attributes (do not apply to scope and type)
    - `delete` for deleting entities, or for deleting temporal instances of attributes.
    - `write` grants `read`, `update` and `create`.
    - `admin` grants `write` and `delete`, the right to manage the permissions on the target and the right to modify the
      types and scopes of entities
    - `own` grants the same access as `admin` .

Restoring a deleted entity requires `create` access to the proposed replacement, and `update` access to the stored
entity (`admin` if the replacement changes its types or scopes, as described below).

Modifying the types or the scopes of an entity requires `admin` access to the entity,
since it changes which permissions apply to it.
Each added scope also requires `create` access through a permission covering the resulting types of the entity and the
added scope (and conversely for each added type). A permission targeting the entity id is not enough for this.

A permission targeting types and scopes gives the right to entities having a matching type **AND** a matching scope 

To manage a permission that targets several types or scopes, the subject needs one grant covering the whole target.
For example, managing type `A` and type `B` through separate permissions does not grant management of a permission targeting `[A,B]` together.

##### Owner permission
An owner permission is created when a scope or entity is created for the first time.
This permission gives the same right as an admin permission, except you cannot add, modify or delete "own" permissions.

#### Permission provision

To create, update, or delete a permission, the subject must have the `admin` action on its target.

##### Special business rules

- Modifying or creating a permission with the "own" action is forbidden
- Combining the "admin" action with the special "any authenticated" assignee (`urn:ngsi-ld:Subject:authenticated`) is forbidden
- Combining a non "read" action with the special "public" assignee (`urn:ngsi-ld:Subject:public`) is forbidden
- Creating a permission with the same assignee, actions, and target as an existing permission is considered redundant
and results in a 303 (See Other) response

##### Create a permission

-  POST /auth/permissions

```json
{
  "id" : "urn:permission:my:id",
  "type" : "Permission",
  "target" : {
    "id" : "my:entity:id"
  },
  "assignee" : "subjectID", 
  "action":  "write",
  "@context": "https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization-compound.jsonld"
}
```

##### Update a permission

-  PATCH /auth/permissions/{id}

A PATCH that includes `action` replaces the permission's action set.
Set `title` or `description` to `null` to clear that field.

Note:

- Modifying a permission will make you the new assigner of this permission. It is not possible to put someone else than you as an assigner.
- If a target is specified, it will entirely replace the previous target.
- Set `title` or `description` to `null` to clear that field.
- providing the action attribute will replace all the actions the permission previously gave.

##### Delete a permission

-  DELETE /auth/permissions/{id}

#### Permission consumption

##### Retrieve a permission

-  GET /auth/permissions/{id}
Note: You can only access permissions that are assigned to you or permissions targeting entities you have at least admin right on

```json
{
  "id" : "urn:permission:my:id",
  "type" : "Permission",
  "target" : {
    "id" : "my:entity:id"
  },
  "assignee" : "subjectID", 
  "action":  "write",
  "@context": "https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization-compound.jsonld"
}
```

You can ask to retrieve the entity and assignee information in the same request by adding `details=true` in the query parameters.
In addition, you can filter what property of the target entity you want to retrieve by adding `detailsPick=attr1`.

The result will look like this:

```json
{
  "action": "read",
  "assignee": {
    "subjectId": "55e64faf-4bda-41cc-98b0-195874cefd29",
    "subjectType": "GROUP",
    "subjectInfo": {
      "name": "Stellio Team"
    }
  },
  "assigner": {
    "subjectId": "91e64bcf-c6da-zt1d-ar70-164f74ce5d75",
    "subjectType": "USER",
    "subjectInfo": {
      "username": "jeanne@dupont.io",
      "givenName": "Jeanne",
      "familyName": "Dupont"
    }
  },
  "target": {
    "id": "my:id",
    "type": "BeeHive",
    "attr1": {
      "type": "Property",
      "value": "some value 1"
    }
  }
}
```

##### Query the permissions that you can administer

-  GET /auth/permissions

You can filter the requested permissions with the following query parameters:

- `targetId=urn:id:1,urn:id:2` to get the permissions targeting entities with id urn:id:1 and urn:id:2
- `targetType=MyType` to get the permissions targeting selected type (note: it supports entity type selection as defined in TS 104 175 §7.2.2)
- `targetScopeQ=/my/Scope` to get the permissions targeting selected scope (note: it supports scope query as defined in TS 104 175 §7.2.5)
- `assignee=my:assignee` to get the permissions directly assigned to “my:assignee”
- `assigner=my:assigner` to get the permissions created by “my:assigner”
- `action=read` to get the permissions giving the right to read
    - the parameter accepts one action
    - the filter matches any action in a permission that grants the requested right. For example, `action=update`
      also matches `write`, `admin`, or `own`.

You can ask to retrieve the entity and the assignee information in the same request by adding `details=true` in the query parameters.
In addition, you can filter what property of the target entity you want to retrieve by adding `detailsPick=attr1`

Other parameter:

 - `sysAttrs=true` to include `createdAt` and `modifiedAt` properties

This endpoint supports the usual pagination parameters (`count`, `limit`, `offset`). They are functionally identical to the query entities operation.

##### Query the permissions assigned to you

-  GET /auth/permissions/assigned

This endpoint supports the same parameters as the previous endpoint (GET /auth/permissions).

### Specific access policy

Stellio supports providing a specific property, called `specificAccessPolicy`, to allow any authenticated user to read or update an entity.

This property can be set at entity creation time. Restoring a deleted entity with this property requires the `admin` right on the entity.

It currently supports the following values:

- `read` (or `AUTH_READ`): create a "read" permission for any authenticated subject
- `update`: create an "update" permission for any authenticated subject
- `write` (or `AUTH_WRITE`): create a "write" permission for any authenticated subject. Since `write` also grants
  `create`, any authenticated subject can then restore the entity after its deletion, as long as its types and scopes
  are unchanged

## Subjects functionalities
> **Warning:** These functionalities only work when the [EGM keycloak image](../admin/authentication_integration.md#integrate-authentication-with-egm-keycloak-image) is configured.

### Get groups the currently authenticated subject belongs to 

This endpoint allows a subject to get the groups it belongs to.

It is available under `/ngsi-ld/v1/auth/subjects/groups` and can be called with a `GET` request.

There are several possible answers:

* If the subject is not _stellio-admin_: 

```json
[
    { 
        "id": "urn:ngsi-ld:Group:01",
        "type": "Group",
        "name": { 
            "type": "Property", 
            "value": "EGM" 
        }, 
        "@context": "https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization-compound.jsonld"
    }
]
```

* If the subject is _stellio-admin_, all groups are returned:

```json
[
    { 
        "id": "urn:ngsi-ld:Group:01",
        "type": "Group",
        "name": { 
            "type": "Property", 
            "value": "EGM" 
        },
        "isMemberOf": {
            "type": "Property", 
            "value": true
        },
        "@context": "https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization-compound.jsonld"
    }
]
```

The body also contains membership information. 

* If authentication is not enabled, a 204 (No content) response is returned. 


### Get users

This endpoint allows a subject with `stellio-admin` role to get a list of all users

It is available under `/ngsi-ld/v1/auth/subjects/users` and can be called with a `GET` request.

* If the subject is not _stellio-admin_, an error 403 is returned
* If the subject is _stellio-admin_, all users are returned (`givenName` and `familyName` are optional fields that may not be part of the response):

```json
[
    {
        "id": "urn:ngsi-ld:User:01",
        "type": "User",
        "username": {
            "type": "Property",
            "value": "username"
        },
        "givenName": {
            "type": "Property",
            "value": "givenname"
        },
        "familyName": {
            "type": "Property",
            "value": "familyname"
        },
        "subjectInfo": {
            "type": "Property",
            "value": {
                "gender": "Male",
                "city": "Nantes"
            }
        },
        "@context": "https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization-compound.jsonld"
    }
]
```

The `subjectInfo` property is present only if other user attributes are known to the system.

* If authentication is not enabled, a 204 (No content) response is returned.

### Delete entities owned by Stellio User if said user is deleted

Stellio allows the deletion of all entities owned by a user, if said user is deleted. 

This feature can be activated by setting `search.on-owner-delete-cascade-entities` to `true` in Search Service  `application.properties` file.

If Stellio is running from `docker-compose`, `search.on-owner-delete-cascade-entities` must be set as an environment variable first in `.env` and set to `true`:

```
SEARCH_ON_OWNER_DELETE_CASCADE_ENTITIES = true
```

Then it can be added in the environment section of `search-service`:

```
SEARCH_ON_OWNER_DELETE_CASCADE_ENTITIES = ${ON_OWNER_DELETE_CASCADE_ENTITIES}
```

## Temporal audit trail

> **Note:** This is a Stellio-specific extension, not part of the NGSI-LD specification. It requires authentication to be enabled.

Stellio records the identity (JWT `sub` claim) of the user who performed each write operation alongside the temporal
audit properties `createdAt`, `modifiedAt`, and `deletedAt`.

### Enabling audit information in temporal queries

Add `options=audit` to any temporal entity query. This works with:

- `GET /ngsi-ld/v1/temporal/entities/{entityId}`
- `GET /ngsi-ld/v1/temporal/entities`
- `POST /ngsi-ld/v1/temporal/entityOperations/query`

The `options=audit` flag is only meaningful when `timeproperty` is set to `createdAt`, `modifiedAt`, or `deletedAt`
(i.e., not `observedAt`, which does not record a subject). It also requires the normalized temporal representation 
(the default); it has no effect with `options=temporalValues` or `options=aggregatedValues`.

**Example request:**

```shell
http GET http://localhost:8080/ngsi-ld/v1/temporal/entities/urn:ngsi-ld:BeeHive:01 \
  Link:$CONTEXT_LINK \
  Authorization:"Bearer my.token" \
  timeproperty==modifiedAt \
  options==audit
```

### Response format

When `options=audit` is set and a `sub` was recorded for an attribute instance, a `sub` property is added to each
instance in the response. The property is defined in the [EGM authorization ontology](https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization.jsonld)
(`https://ontology.eglobalmark.com/authorization#sub`); it compacts to `sub` when that context is included.

```json
{
  "id": "urn:ngsi-ld:BeeHive:01",
  "type": "BeeHive",
  "name": [
    {
      "type": "Property",
      "value": "My Beehive",
      "modifiedAt": "2026-06-15T10:00:00Z",
      "sub": {
        "type": "Property",
        "value": "urn:ngsi-ld:User:<uuid>"
      }
    }
  ],
  "@context": [
    "https://easy-global-market.github.io/ngsild-api-data-models/authorization/jsonld-contexts/authorization.jsonld",
    "https://uri.etsi.org/ngsi-ld/v1/ngsi-ld-core-context-v1.9.jsonld"
  ]
}
```

If no `sub` was recorded for an instance (e.g., the write was performed without authentication), the property is
omitted for that instance.
