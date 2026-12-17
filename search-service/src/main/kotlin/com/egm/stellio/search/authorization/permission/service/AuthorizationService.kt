package com.egm.stellio.search.authorization.permission.service

import arrow.core.Either
import com.egm.stellio.search.authorization.permission.model.Action
import com.egm.stellio.search.entity.model.Entity
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.NgsiLdEntity
import com.egm.stellio.shared.model.Scope
import java.net.URI

interface AuthorizationService {
    suspend fun getAccessRightWithClauseAndFilter(action: Action = Action.READ): WithAndFilter?

    suspend fun userIsAdmin(): Either<APIException, Unit>
    suspend fun userCanCreateEntity(entity: NgsiLdEntity): Either<APIException, Unit>
    suspend fun userCanReadEntity(entityId: URI): Either<APIException, Unit>
    suspend fun userCanUpdateEntity(entityId: URI): Either<APIException, Unit>
    suspend fun userCanAdminEntity(entityId: URI): Either<APIException, Unit>
    suspend fun userCanModifyEntity(
        currentEntity: Entity,
        newTypes: List<ExpandedTerm>,
        newScopes: List<Scope>?
    ): Either<APIException, Unit>
    suspend fun userCanDeleteEntity(entityId: URI): Either<APIException, Unit>
    suspend fun userCanSetSpecificAccessPolicy(entityId: URI): Either<APIException, Unit>

    suspend fun createEntityOwnerRight(entityId: URI): Either<APIException, Unit>
    suspend fun createEntitiesOwnerRights(entitiesId: List<URI>): Either<APIException, Unit>
    suspend fun createScopesOwnerRights(scopes: List<Scope>): Either<APIException, Unit>
    suspend fun createGlobalPermission(entityId: URI, action: Action): Either<APIException, Unit>
    suspend fun removeRightsOnEntity(entityId: URI): Either<APIException, Unit>

    suspend fun getGroupsMemberships(
        offset: Int,
        limit: Int
    ): Either<APIException, Pair<Int, List<ExpandedEntity>>>

    suspend fun getUsers(
        offset: Int,
        limit: Int,
        contexts: List<String>,
    ): Either<APIException, Pair<Int, List<ExpandedEntity>>>
}
