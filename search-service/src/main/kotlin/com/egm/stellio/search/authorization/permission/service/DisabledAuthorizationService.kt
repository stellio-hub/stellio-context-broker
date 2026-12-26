package com.egm.stellio.search.authorization.permission.service

import arrow.core.Either
import arrow.core.right
import com.egm.stellio.search.authorization.permission.model.Action
import com.egm.stellio.search.entity.model.Entity
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.NgsiLdEntity
import com.egm.stellio.shared.model.Scope
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import java.net.URI

@Component
@ConditionalOnProperty("application.authentication.enabled", havingValue = "false")
class DisabledAuthorizationService : AuthorizationService {
    override suspend fun userIsAdmin(): Either<APIException, Unit> = Unit.right()

    override suspend fun userCanCreateEntity(entity: NgsiLdEntity): Either<APIException, Unit> = Unit.right()

    override suspend fun getAccessRightWithClauseAndFilter(action: Action): WithAndFilter? = null

    override suspend fun userCanReadEntity(entityId: URI): Either<APIException, Unit> =
        Unit.right()

    override suspend fun userCanUpdateEntity(entityId: URI): Either<APIException, Unit> =
        Unit.right()

    override suspend fun userCanAdminEntity(entityId: URI): Either<APIException, Unit> =
        Unit.right()

    override suspend fun userCanModifyEntity(
        currentEntity: Entity,
        newTypes: List<ExpandedTerm>,
        newScopes: List<Scope>?
    ): Either<APIException, Unit> = Unit.right()

    override suspend fun userCanDeleteEntity(entityId: URI): Either<APIException, Unit> =
        Unit.right()

    override suspend fun userCanSetSpecificAccessPolicy(entityId: URI): Either<APIException, Unit> =
        Unit.right()

    override suspend fun createEntityOwnerRight(entityId: URI): Either<APIException, Unit> =
        Unit.right()

    override suspend fun createGlobalPermission(entityId: URI, action: Action): Either<APIException, Unit> =
        Unit.right()

    override suspend fun createEntitiesOwnerRights(
        entitiesId: List<URI>
    ): Either<APIException, Unit> = Unit.right()

    override suspend fun createScopesOwnerRights(scopes: List<Scope>): Either<APIException, Unit> =
        Unit.right()

    override suspend fun removeRightsOnEntity(entityId: URI): Either<APIException, Unit> = Unit.right()

    override suspend fun getGroupsMemberships(
        offset: Int,
        limit: Int
    ): Either<APIException, Pair<Int, List<ExpandedEntity>>> = Pair(-1, emptyList<ExpandedEntity>()).right()

    override suspend fun getUsers(
        offset: Int,
        limit: Int,
        contexts: List<String>,
    ): Either<APIException, Pair<Int, List<ExpandedEntity>>> = Pair(-1, emptyList<ExpandedEntity>()).right()
}
