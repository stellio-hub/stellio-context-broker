package com.egm.stellio.search.authorization.permission.service

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.left
import arrow.core.raise.either
import arrow.core.right
import com.egm.stellio.search.authorization.permission.model.Action
import com.egm.stellio.search.authorization.permission.model.Permission
import com.egm.stellio.search.authorization.permission.model.PermissionFilters
import com.egm.stellio.search.authorization.permission.model.PermissionFilters.Companion.PermissionKind
import com.egm.stellio.search.authorization.permission.model.TargetAsset
import com.egm.stellio.search.authorization.subject.service.SubjectReferentialService
import com.egm.stellio.search.common.util.allToMappedList
import com.egm.stellio.search.common.util.execute
import com.egm.stellio.search.common.util.oneToResult
import com.egm.stellio.search.common.util.toBoolean
import com.egm.stellio.search.common.util.toInt
import com.egm.stellio.search.common.util.toList
import com.egm.stellio.search.common.util.toOptionalList
import com.egm.stellio.search.common.util.toUri
import com.egm.stellio.search.common.util.toZonedDateTime
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.AccessDeniedException
import com.egm.stellio.shared.model.AlreadyExistsException
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.NgsiLdEntity
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.model.Scope
import com.egm.stellio.shared.model.SeeOtherException
import com.egm.stellio.shared.util.Claims
import com.egm.stellio.shared.util.ErrorMessages.Permission.permissionAlreadyCoveredMessage
import com.egm.stellio.shared.util.ErrorMessages.Permission.permissionAlreadyExistsMessage
import com.egm.stellio.shared.util.ErrorMessages.Permission.permissionNotFoundMessage
import com.egm.stellio.shared.util.ErrorMessages.Permission.unauthorizedTargetMessage
import com.egm.stellio.shared.util.Sub
import com.egm.stellio.shared.util.buildScopeQQuery
import com.egm.stellio.shared.util.buildTypeQuery
import com.egm.stellio.shared.util.containStellioAdmin
import com.egm.stellio.shared.util.escapeSingleQuotes
import com.egm.stellio.shared.util.toSqlArray
import com.egm.stellio.shared.util.toSqlList
import com.egm.stellio.shared.util.toUri
import org.springframework.data.r2dbc.core.R2dbcEntityTemplate
import org.springframework.data.r2dbc.core.delete
import org.springframework.data.relational.core.query.Criteria.where
import org.springframework.data.relational.core.query.Query.query
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.r2dbc.core.bind
import org.springframework.stereotype.Component
import org.springframework.transaction.annotation.Transactional
import java.net.URI

typealias WithAndFilter = Pair<String, String>

@Component
class PermissionService(
    private val databaseClient: DatabaseClient,
    private val r2dbcEntityTemplate: R2dbcEntityTemplate,
    private val applicationProperties: ApplicationProperties,
    private val subjectReferentialService: SubjectReferentialService,
) {
    @Transactional
    suspend fun create(
        permission: Permission,
        ignoreDuplicate: Boolean = false
    ): Either<APIException, Unit> = either {
        checkExistence(permission.id, true).bind()
        val duplicateCheckResult = checkDuplicate(permission)
        if (ignoreDuplicate && duplicateCheckResult.leftOrNull() is SeeOtherException)
            return@either
        duplicateCheckResult.bind()
        upsert(permission).bind()
    }

    @Transactional
    suspend fun upsert(
        permission: Permission,
    ): Either<APIException, Unit> = either {
        permission.validate().bind()

        val insertStatement =
            """
            INSERT INTO permission(
                id,
                target_id,
                target_scopes,
                target_types,
                assignee,
                action,
                created_at,
                modified_at,
                assigner,
                title,
                description
            )
            VALUES(
                :id,
                :target_id,
                :target_scopes,
                :target_types,
                :assignee,
                :action,
                :created_at,
                :modified_at,
                :assigner,
                :title,
                :description
            ) 
            ON CONFLICT (id) 
                DO UPDATE SET target_id = :target_id,
                    target_scopes = :target_scopes,
                    target_types = :target_types,
                    assignee = :assignee,
                    action = :action,
                    created_at = :created_at,
                    modified_at = :modified_at,
                    assigner = :assigner,
                    title = :title,
                    description = :description
            """.trimIndent()
        databaseClient.sql(insertStatement)
            .bind("id", permission.id)
            .bind("target_id", permission.target.id)
            .bind("target_scopes", permission.target.scopes?.toTypedArray())
            .bind("target_types", permission.target.storedTypes()?.toTypedArray())
            .bind("assignee", permission.assignee)
            .bind("action", permission.action.sorted().map { it.value }.toTypedArray())
            .bind("created_at", permission.createdAt)
            .bind("modified_at", permission.modifiedAt)
            .bind("assigner", permission.assigner)
            .bind("title", permission.title)
            .bind("description", permission.description)
            .execute().bind()
    }

    suspend fun getNewScopesFromList(
        scopes: List<Scope>,
    ): Either<APIException, List<Scope>> =
        databaseClient.sql(
            """
                WITH existing_scopes AS (
                  SELECT DISTINCT unnest(target_scopes) AS scopes
                  FROM permission
                )
                SELECT ARRAY(
                  SELECT unnest(${scopes.toSqlArray()})
                  EXCEPT
                  SELECT scopes FROM existing_scopes
                ) AS result
            """.trimIndent()
        ).oneToResult { toList(it["result"]) }

    suspend fun checkExistence(
        id: URI,
        inverse: Boolean = false
    ): Either<APIException, Unit> =
        databaseClient.sql(
            """
            SELECT exists (
                SELECT 1
                FROM permission
                WHERE id = :id
            ) as exists
            """.trimIndent()
        ).bind("id", id)
            .oneToResult { toBoolean(it["exists"]) }
            .flatMap {
                if (it && !inverse)
                    Unit.right()
                else if (!it && inverse)
                    Unit.right()
                else if (it)
                    AlreadyExistsException(permissionAlreadyExistsMessage(id)).left()
                else
                    ResourceNotFoundException(permissionNotFoundMessage(id)).left()
            }

    suspend fun checkDuplicate(
        permission: Permission
    ): Either<APIException, Unit> {
        val targetIdIsIncludedFilter = permission.target.id?.toString()?.escapeSingleQuotes()
            ?.let { " target_id = '$it'" }
            ?: "target_id is null"
        val targetTypesAreIncludedFilter =
            permission.target.storedTypes()?.let { "(target_types is null OR target_types @> ${it.toSqlArray()})" }
                ?: "target_types is null"
        val targetScopesAreIncludedFilter =
            permission.target.scopes?.let { "(target_scopes is null OR target_scopes @> ${it.toSqlArray()})" }
                ?: "target_scopes is null"

        val targetIsIncludedFilter =
            listOf(targetIdIsIncludedFilter, targetTypesAreIncludedFilter, targetScopesAreIncludedFilter)
                .joinToString(" AND ")

        return databaseClient.sql(
            """
                SELECT id
                FROM permission
                WHERE action = :action
                AND $targetIsIncludedFilter
                AND assignee = :assignee
            """.trimIndent()
        )
            .bind("action", permission.action.sorted().map { it.value }.toTypedArray())
            .bind("assignee", permission.assignee)
            .allToMappedList { toUri(it["id"]) }
            .let {
                if (it.isNotEmpty()) {
                    val duplicateId = it.first()
                    SeeOtherException(
                        permissionAlreadyCoveredMessage(duplicateId),
                        location = URI("/ngsi-ld/v1/auth/permissions/$duplicateId")
                    ).left()
                } else
                    Unit.right()
            }
    }

    suspend fun getById(id: URI): Either<APIException, Permission> = either {
        checkExistence(id).bind()

        val selectStatement =
            """
            SELECT id,
                target_id,
                target_scopes,
                target_types,
                assignee,
                action,
                created_at,
                modified_at,
                assigner,
                title,
                description
            FROM permission  
            WHERE id = :id
            """.trimIndent()

        return databaseClient.sql(selectStatement)
            .bind("id", id)
            .oneToResult { rowToPermission(it) }
            .bind()
    }

    suspend fun delete(id: URI): Either<APIException, Unit> = either {
        checkExistence(id).bind()
        r2dbcEntityTemplate.delete<Permission>()
            .matching(query(where("id").`is`(id)))
            .execute()
    }

    suspend fun getPermissions(
        filters: PermissionFilters = PermissionFilters(),
        limit: Int = Int.MAX_VALUE,
        offset: Int = 0,
    ): Either<APIException, List<Permission>> = either {
        // add a filter that only return permission matching the received PermissionFilter
        val filterQuery = buildPermissionFiltersWhereStatement(filters).bind()
        // add a filter that only return permission the current subject administrate
        val (withClause, authorizationFilter) = buildPermissionAuthorizationFilter(filters.kind).bind()
        val selectStatement =
            """
            $withClause
                
            SELECT 
                permission.id,
                permission.target_id,
                permission.target_scopes,
                permission.target_types,
                permission.assignee,
                permission.action,
                permission.created_at,
                permission.modified_at,
                permission.assigner,
                permission.title,
                permission.description
            FROM permission
            LEFT JOIN entity_payload ON permission.target_id = entity_payload.entity_id
            WHERE $filterQuery 
            AND $authorizationFilter
            ORDER BY permission.created_at
            LIMIT :limit
            OFFSET :offset
            """.trimIndent()

        databaseClient.sql(selectStatement)
            .bind("limit", limit)
            .bind("offset", offset)
            .allToMappedList { rowToPermission(it) }
            .bindAll()
    }

    suspend fun getPermissionsCount(
        filters: PermissionFilters = PermissionFilters(),
    ): Either<APIException, Int> = either {
        val filterQuery = buildPermissionFiltersWhereStatement(filters).bind()
        val (withClause, authorizationFilter) = buildPermissionAuthorizationFilter(filters.kind).bind()

        val selectStatement =
            """
            $withClause
            
            SELECT count(distinct permission.id)
            FROM permission
            LEFT JOIN entity_payload ON permission.target_id = entity_payload.entity_id
            WHERE $filterQuery 
            AND $authorizationFilter
            """.trimIndent()

        databaseClient.sql(selectStatement)
            .oneToResult { toInt(it["count"]) }.bind()
    }

    @Transactional
    suspend fun removePermissionsOnEntity(entityId: URI): Either<APIException, Unit> =
        databaseClient
            .sql(
                """
                DELETE FROM permission
                WHERE target_id = :entity_id
                """.trimIndent()
            )
            .bind("entity_id", entityId)
            .execute()

    suspend fun getEntitiesIdsOwnedBySubject(
        subjectId: Sub
    ): Either<APIException, List<URI>> = either {
        databaseClient
            .sql(
                """
                SELECT target_id 
                FROM permission
                WHERE assignee = :sub
                AND 'own' = ANY(action)
                AND target_id IS NOT NULL
                """.trimIndent()
            )
            .bind("sub", subjectId)
            .allToMappedList { toUri(it["target_id"]) }
    }

    internal suspend fun checkHasPermissionOnEntity(
        entityId: URI,
        action: Action
    ): Either<APIException, Boolean> = either {
        val claims = subjectReferentialService.getCurrentSubjectClaims().bind()

        claims.containStellioAdmin() || hasPermissionOnEntity(claims, entityId, action).bind()
    }

    internal suspend fun hasCreateGrant(claims: Claims, entity: NgsiLdEntity): Either<APIException, Boolean> =
        hasPermissionOnEntityState(claims, entity.id, entity.types, entity.scopes, Action.CREATE)

    // checks the permissions against the given types and scopes instead of the stored ones;
    // with a null entityId, permissions targeting an entity id are ignored
    internal suspend fun hasPermissionOnEntityState(
        claims: Claims,
        entityId: URI?,
        types: List<ExpandedTerm>,
        scopes: List<Scope>?,
        action: Action
    ): Either<APIException, Boolean> =
        permissionQueryForEntity(
            claims,
            entityId,
            action,
            "SELECT CAST(:types AS text[]) AS types, CAST(:scopes AS text[]) AS scopes"
        )
            .bind("types", types.toTypedArray())
            .bind("scopes", scopes.orEmpty().ifEmpty { listOf("@none") }.toTypedArray())
            .oneToResult { it["count"] as Long >= 1L }

    internal suspend fun hasPermissionOnEntity(
        claims: Claims,
        entityId: URI,
        action: Action
    ): Either<APIException, Boolean> = permissionQueryForEntity(
        claims,
        entityId,
        action,
        "SELECT types, scopes FROM entity_payload WHERE entity_id = :entity_id"
    ).oneToResult { it["count"] as Long >= 1L }

    private fun permissionQueryForEntity(
        claims: Claims,
        entityId: URI?,
        action: Action,
        entitySource: String
    ): DatabaseClient.GenericExecuteSpec = databaseClient
        .sql(
            """
                SELECT COUNT(id) as count
                FROM permission
                LEFT JOIN ($entitySource) AS entity ON TRUE
                WHERE ${buildIsAssigneeFilter(claims)}
                AND (
                    ${if (entityId != null) "target_id = :entity_id" else "FALSE"}
                    OR (
                        permission.target_id is null 
                        AND
                        entity.types IS NOT NULL
                        AND
                        (permission.target_scopes is null OR permission.target_scopes &&
                            COALESCE(entity.scopes, ARRAY['@none']))
                        AND
                        (permission.target_types is null OR permission.target_types && entity.types)
                    )
                )
                AND action && :actions
            """.trimIndent()
        )
        .let { spec -> entityId?.let { spec.bind("entity_id", it) } ?: spec }
        .bind("actions", action.includedIn().map { it.value }.toTypedArray())

    fun buildAsRightOnEntityFilter(
        action: Action,
        uuids: List<Sub>,
        entityIdColumn: String = "entity_payload.entity_id"
    ): String = """
        (
            -- You have the right on an entity
            -- if you have a permission targeting the entity id
            $entityIdColumn in (
              SELECT target_id
              FROM permission
              WHERE ${buildIsAssigneeFilter(uuids)}
              AND target_id IS NOT NULL
              AND action && ${action.includedInSql()}
           ) 
           OR 
           -- if you have a permission on a type and a scope of the entity
           exists (
               SELECT 1
               FROM candidate_permissions as cp
               WHERE entity_payload.entity_id IS NOT NULL
               AND (cp.target_types is null OR cp.target_types && types)
               AND (cp.target_scopes is null OR cp.target_scopes && COALESCE(scopes, ARRAY['@none']))
           )
        )
    """.trimIndent()

    internal suspend fun hasPermissionOnTarget(
        target: TargetAsset,
        action: Action,
    ): Either<APIException, Unit> = either {
        if (!applicationProperties.authentication.enabled)
            return Unit.right()

        val claims = subjectReferentialService.getCurrentSubjectClaims().bind()

        if (!claims.containStellioAdmin() && !subjectsHavePermissionsOnTarget(claims, target, action).bind())
            AccessDeniedException(unauthorizedTargetMessage(target.toString())).left().bind()
        else Unit.right()
    }

    private suspend fun subjectsHavePermissionsOnTarget(
        claims: Claims,
        target: TargetAsset,
        action: Action
    ): Either<APIException, Boolean> {
        if (target.isTargetingEntity())
            return hasPermissionOnEntity(claims, target.id!!, action)

        return databaseClient
            .sql(
                """
                SELECT COUNT(id) as count
                FROM permission
                WHERE ${buildIsAssigneeFilter(claims)}
                AND target_id IS NULL
                AND (target_types IS NULL OR target_types @> :types)
                AND (target_scopes IS NULL OR target_scopes @> :scopes)
                AND action && :actions
                """.trimIndent()
            )
            .bind("types", target.storedTypes()?.toTypedArray())
            .bind("scopes", target.scopes?.toTypedArray())
            .bind("actions", action.includedIn().map { it.value }.toTypedArray())
            .oneToResult { it["count"] as Long >= 1L }
    }

    private suspend fun buildPermissionAuthorizationFilter(
        kind: PermissionKind = PermissionKind.ADMIN
    ): Either<APIException, WithAndFilter> = either {
        val claims = subjectReferentialService.getCurrentSubjectClaims().bind()
        when (kind) {
            // you can fetch the permission assigned to you
            PermissionKind.ASSIGNED -> "" to buildIsAssigneeFilter(claims)
            // or you can fetch the permission you administrate
            PermissionKind.ADMIN -> buildAdministratedPermissionFilter(claims).bind()
        }
    }

    private fun buildIsAssigneeFilter(claims: Claims): String =
        "(assignee IN ${claims.toSqlList()})"

    private suspend fun buildAdministratedPermissionFilter(claims: Claims): Either<APIException, WithAndFilter> =
        either {
            if (claims.containStellioAdmin())
                "" to "true"
            else {
                val withClause = buildCandidatePermissionsWithStatement(Action.MANAGE_PERMISSION, claims)
                val entityFilter = buildAsRightOnEntityFilter(Action.MANAGE_PERMISSION, claims, "permission.target_id")
                val filterClause = """
                (
                    -- if the permission target an entity, you need to admin this entity
                    (
                        target_id is not null 
                        AND $entityFilter
                    )   
                    OR
                    -- if the permission target types and scopes, you need to administrate this types and scopes
                    (
                       target_id is null  
                       AND  exists (
                           SELECT 1
                           FROM candidate_permissions as cp
                           WHERE (cp.target_types IS NULL OR cp.target_types @> permission.target_types)
                           AND (cp.target_scopes IS NULL OR cp.target_scopes @> permission.target_scopes)
                       )
                    )
                )
                """.trimIndent()
                withClause to filterClause
            }
        }

    fun buildCandidatePermissionsWithStatement(
        action: Action,
        claims: Claims
    ): String = """
        WITH candidate_permissions AS (
            SELECT
                target_types,
                target_scopes
            FROM permission
            WHERE ${buildIsAssigneeFilter(claims)}
            AND target_id IS NULL
            AND action && ${action.includedInSql()}
        )
    """.trimIndent()

    private suspend fun buildPermissionFiltersWhereStatement(
        permissionFilters: PermissionFilters
    ): Either<APIException, String> = either {
        val actionFilter = permissionFilters.action?.let { action ->
            "action && ${action.includedInSql()}"
        }

        val assigneeFilter = permissionFilters.assignee?.let {
            buildIsAssigneeFilter(listOf(it))
        }

        val assignerFilter = permissionFilters.assigner?.let { assigner ->
            "assigner = '${assigner.escapeSingleQuotes()}'"
        }

        //  targetTypeFilter also return permission targeting entity with this type
        val targetTypeFilter = buildTypeQuery(
            permissionFilters.targetTypeSelection,
            "target_types"
        )

        // targetScopeFilter also return permission targeting entity with this scope
        val targetScopeFilter = if (!permissionFilters.targetScopeSelection.isNullOrEmpty())
            """
                -- target scope selection filter
                ( ${buildScopeQQuery(permissionFilters.targetScopeSelection, columnName = "target_scopes")} )
            """.trimIndent()
        else null

        // targetIdFilter return permission targeting type or scope who include the entity with targetId
        val idFilter = if (!permissionFilters.ids.isNullOrEmpty())
            """
                -- targetId filter
                (
                  (
                      target_id is not null AND
                      target_id in ${permissionFilters.ids.toSqlList()}
                  )
                  OR
                  (
                      entity_id in ${permissionFilters.ids.toSqlList()}
                  )
                )
            """.trimIndent()
        else null

        val filters =
            listOfNotNull(idFilter, actionFilter, assigneeFilter, assignerFilter, targetTypeFilter, targetScopeFilter)

        if (filters.isEmpty()) "true" else filters.joinToString(" AND ")
    }

    companion object {

        private fun rowToPermission(row: Map<String, Any>): Either<APIException, Permission> = either {
            Permission(
                id = toUri(row["id"]),
                createdAt = toZonedDateTime(row["created_at"]),
                modifiedAt = toZonedDateTime(row["modified_at"]),
                target = TargetAsset.fromStorage(
                    id = (row["target_id"] as? String)?.toUri(),
                    types = toOptionalList(row["target_types"]),
                    scopes = toOptionalList(row["target_scopes"])
                ),
                action = toList<String>(row["action"]).map { Action.fromString(it).bind() }.toSet(),
                assigner = row["assigner"] as? String,
                assignee = row["assignee"] as String,
                title = row["title"] as? String,
                description = row["description"] as? String
            )
        }
    }
}
