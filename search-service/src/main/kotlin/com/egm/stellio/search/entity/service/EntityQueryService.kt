package com.egm.stellio.search.entity.service

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.left
import arrow.core.raise.either
import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.authorization.permission.service.WithAndFilter
import com.egm.stellio.search.common.model.Collation
import com.egm.stellio.search.common.util.allToMappedList
import com.egm.stellio.search.common.util.oneToResult
import com.egm.stellio.search.common.util.toUri
import com.egm.stellio.search.common.util.wrapToAndClause
import com.egm.stellio.search.entity.model.EntitiesQuery
import com.egm.stellio.search.entity.model.EntitiesQueryFromGet
import com.egm.stellio.search.entity.model.EntitiesQueryFromPost
import com.egm.stellio.search.entity.model.Entity
import com.egm.stellio.search.entity.util.rowToEntity
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.util.ErrorMessages.Entity.entityNotFoundMessage
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.unavailableCollationMessage
import com.egm.stellio.shared.util.buildQQuery
import com.egm.stellio.shared.util.buildScopeQQuery
import com.egm.stellio.shared.util.buildTypeQuery
import com.egm.stellio.shared.util.escapeSingleQuotes
import com.egm.stellio.shared.util.toSqlArray
import com.egm.stellio.shared.util.toSqlList
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.net.URI

@Service
class EntityQueryService(
    private val databaseClient: DatabaseClient,
    private val authorizationService: AuthorizationService
) {
    @Transactional(readOnly = true)
    suspend fun queryEntity(
        entityId: URI,
        excludeDeleted: Boolean = true
    ): Either<APIException, ExpandedEntity> = either {
        val entity = retrieve(entityId, excludeDeleted).bind()
        authorizationService.userCanReadEntity(entityId).bind()

        entity.toExpandedEntity()
    }

    @Transactional(readOnly = true)
    suspend fun queryEntities(
        entitiesQuery: EntitiesQuery
    ): Either<APIException, Pair<List<ExpandedEntity>, Int>> = either {
        entitiesQuery.ordering.collation?.let { checkCollation(it).bind() }
        val accessRightWithAndFilter = authorizationService.getAccessRightWithClauseAndFilter()

        val entitiesIds = queryEntities(entitiesQuery, accessRightWithAndFilter)
        val count = queryEntitiesCount(entitiesQuery, accessRightWithAndFilter).bind()

        // we can have an empty list of entities with a non-zero count (e.g., offset too high)
        if (entitiesIds.isEmpty())
            return@either Pair(emptyList(), count)

        val entitiesPayloads = retrieve(entitiesIds).map { it.toExpandedEntity() }

        Pair(entitiesPayloads, count).right().bind()
    }

    suspend fun checkCollation(collation: Collation): Either<APIException, Unit> =
        databaseClient
            .sql("SELECT collname FROM pg_collation WHERE collname = :name AND pg_collation_is_visible(oid)")
            .bind("name", collation.sqlName)
            .oneToResult(BadRequestDataException(unavailableCollationMessage(collation.tag))) { }

    suspend fun queryEntities(
        entitiesQuery: EntitiesQuery,
        accessRightWithAndFilter: WithAndFilter?,
    ): List<URI> =
        queryEntities(
            entitiesQuery,
            true,
            accessRightWithAndFilter
        )

    suspend fun queryEntities(
        entitiesQuery: EntitiesQuery,
        excludeDeleted: Boolean = true,
        accessRightWithAndFilter: WithAndFilter?,
    ): List<URI> {
        val (adminPermissionWithClause, accessRightFilter) = accessRightWithAndFilter ?: "" to null
        val filterQuery = buildFullEntitiesFilter(entitiesQuery, accessRightFilter)
        val selectedColumns =
            listOf("entity_payload.entity_id", "entity_payload.created_at") + entitiesQuery.ordering.toSqlKeys()
        val orderBy = entitiesQuery.ordering.toSQL()
        val limit = entitiesQuery.paginationQuery.limit

        val selectQuery =
            """
            $adminPermissionWithClause
            
            SELECT entity_id
            FROM (
                SELECT ${selectedColumns.joinToString(", ")}
                FROM entity_payload
                LEFT JOIN temporal_entity_attribute tea
                ON tea.entity_id = entity_payload.entity_id 
                    ${if (excludeDeleted) " AND tea.deleted_at is null " else ""}
                WHERE $filterQuery
                ${if (excludeDeleted) " AND entity_payload.deleted_at is null " else ""}
                GROUP BY entity_payload.entity_id
            ) AS entities
            ORDER BY $orderBy
            ${if (limit == -1) "LIMIT ALL" else "LIMIT $limit"}
            OFFSET :offset   
            """.trimIndent()

        return databaseClient
            .sql(selectQuery)
            .bind("offset", entitiesQuery.paginationQuery.offset)
            .allToMappedList { toUri(it["entity_id"]) }
    }

    suspend fun queryEntitiesCount(
        entitiesQuery: EntitiesQuery,
        accessRightWithAndFilter: WithAndFilter?,
    ): Either<APIException, Int> =
        queryEntitiesCount(
            entitiesQuery,
            true,
            accessRightWithAndFilter
        )

    suspend fun queryEntitiesCount(
        entitiesQuery: EntitiesQuery,
        excludeDeleted: Boolean = true,
        accessRightWithAndFilter: WithAndFilter?
    ): Either<APIException, Int> {
        val (adminPermissionWithClause, accessRightFilter) = accessRightWithAndFilter ?: "" to null
        val filterQuery = buildFullEntitiesFilter(entitiesQuery, accessRightFilter)

        val countQuery =
            """
            $adminPermissionWithClause    
                
            SELECT count(distinct(entity_payload.entity_id)) as count_entity
            FROM entity_payload
            LEFT JOIN temporal_entity_attribute tea
            ON tea.entity_id = entity_payload.entity_id
                ${if (excludeDeleted) " AND tea.deleted_at is null " else ""}
            WHERE $filterQuery
            ${if (excludeDeleted) " AND entity_payload.deleted_at is null " else ""}
            """.trimIndent()

        return databaseClient
            .sql(countQuery)
            .oneToResult { it["count_entity"] as Long }
            .map { it.toInt() }
    }

    private fun buildFullEntitiesFilter(entitiesQuery: EntitiesQuery, accessRightFilter: String?): String =
        buildEntitiesQueryFilter(
            entitiesQuery,
            accessRightFilter
        ).let { sqlFilter ->
            entitiesQuery.q?.let { q ->
                sqlFilter.wrapToAndClause(
                    buildQQuery(
                        q,
                        entitiesQuery.jsonKeys,
                        entitiesQuery.expandValues,
                        entitiesQuery.langProperties,
                        entitiesQuery.contexts
                    )
                )
            } ?: sqlFilter
        }.let { sqlFilter ->
            entitiesQuery.scopeQ?.let { scopeQ ->
                sqlFilter.wrapToAndClause(buildScopeQQuery(scopeQ))
            } ?: sqlFilter
        }.let { sqlFilter ->
            entitiesQuery.geoQuery?.let { geoQuery ->
                sqlFilter.wrapToAndClause(geoQuery.buildSqlFilter())
            } ?: sqlFilter
        }.let { sqlFilter ->
            // if local=true, there may have no query parameter provided
            if (sqlFilter.trim().isEmpty()) {
                "1 = 1"
            } else sqlFilter
        }

    fun buildEntitiesQueryFilter(
        entitiesQuery: EntitiesQuery,
        accessRightFilter: String?
    ): String =
        when (entitiesQuery) {
            is EntitiesQueryFromGet -> buildEntitiesQueryFilterFromGet(entitiesQuery, accessRightFilter)
            is EntitiesQueryFromPost -> buildEntitiesQueryFilterFromPost(entitiesQuery, accessRightFilter)
        }

    fun buildEntitiesQueryFilterFromGet(
        entitiesQuery: EntitiesQueryFromGet,
        accessRightFilter: String?
    ): String {
        val formattedIds =
            if (entitiesQuery.ids.isNotEmpty())
                "entity_payload.entity_id in ${entitiesQuery.ids.toSqlList()}"
            else null
        val formattedIdPattern =
            if (!entitiesQuery.idPattern.isNullOrEmpty())
                "entity_payload.entity_id ~ '${entitiesQuery.idPattern.escapeSingleQuotes()}'"
            else null
        val formattedType = buildTypeQuery(entitiesQuery.typeSelection)
        val formattedAttrs =
            if (entitiesQuery.attrs.isNotEmpty())
                "attribute_name in ${entitiesQuery.attrs.toSqlList()}"
            else null

        val queryFilter =
            listOfNotNull(
                formattedIds,
                formattedIdPattern,
                formattedType,
                formattedAttrs,
                accessRightFilter
            )

        return queryFilter.joinToString(separator = " AND ")
    }

    fun buildEntitiesQueryFilterFromPost(
        entitiesQuery: EntitiesQueryFromPost,
        accessRightFilter: String?
    ): String {
        val formattedAttrs =
            if (entitiesQuery.attrs.isNotEmpty())
                "attribute_name in ${entitiesQuery.attrs.toSqlList()}"
            else null
        val entitySelectorFilter = entitiesQuery.entitySelectors?.map { entitySelector ->
            val formattedId =
                entitySelector.id?.toString()?.escapeSingleQuotes()
                    ?.let { "entity_payload.entity_id = '$it'" }
            val formattedIdPattern =
                entitySelector.idPattern?.escapeSingleQuotes()
                    ?.let { "entity_payload.entity_id ~ '$it'" }
            val formattedType = buildTypeQuery(entitySelector.typeSelection)

            listOfNotNull(
                formattedId,
                formattedIdPattern,
                formattedType,
                formattedAttrs,
                accessRightFilter
            ).joinToString(separator = " AND ")
                .ifEmpty { "true" }
                .let { "($it)" }
        }

        return entitySelectorFilter?.joinToString(separator = " OR ") ?: " true "
    }

    suspend fun retrieve(entityId: URI, excludeDeleted: Boolean = true): Either<APIException, Entity> =
        databaseClient.sql(
            """
            SELECT * from entity_payload
            WHERE entity_id = :entity_id
            ${if (excludeDeleted) " and deleted_at is null " else ""}
            """.trimIndent()
        )
            .bind("entity_id", entityId)
            .oneToResult(ResourceNotFoundException(entityNotFoundMessage(entityId.toString()))) { it.rowToEntity() }

    suspend fun getExpiredEntitiesIds(): List<URI> =
        databaseClient.sql(
            """
            SELECT entity_id
            FROM entity_payload
            WHERE expires_at < now()
            AND deleted_at is null
            """.trimIndent()
        ).allToMappedList { toUri(it["entity_id"]) }

    suspend fun retrieve(entitiesIds: List<URI>): List<Entity> =
        databaseClient.sql(
            """
            SELECT * from entity_payload
            WHERE entity_id IN (:entities_ids)
            ORDER BY array_position(${entitiesIds.toSqlArray()}, entity_id)
            """.trimIndent()
        )
            .bind("entities_ids", entitiesIds)
            .allToMappedList { it.rowToEntity() }

    suspend fun checkEntityExistence(entityId: URI, excludeDeleted: Boolean = true): Either<APIException, Unit> {
        val selectQuery =
            """
            select 
                exists(
                    select 1 
                    from entity_payload 
                    where entity_id = :entity_id
                    ${if (excludeDeleted) " and deleted_at is null " else ""}
                ) as entityExists;
            """.trimIndent()

        return databaseClient
            .sql(selectQuery)
            .bind("entity_id", entityId)
            .oneToResult { it["entityExists"] as Boolean }
            .flatMap {
                if (it)
                    Unit.right()
                else
                    ResourceNotFoundException(entityNotFoundMessage(entityId.toString())).left()
            }
    }

    /**
     * Used for checks before creating a (temporal) entity. Allows to know if the entity does not exist,
     * or, if it exists, whether it is currently deleted (in which case, it may be possible to create it again
     * if authorized)
     */
    suspend fun isMarkedAsDeleted(entityId: URI): Either<APIException, Boolean> {
        val selectQuery =
            """
            select entity_id, deleted_at
            from entity_payload 
            where entity_id = :entity_id
            """.trimIndent()

        return databaseClient
            .sql(selectQuery)
            .bind("entity_id", entityId)
            .oneToResult { it["deleted_at"] != null }
    }

    suspend fun filterExistingEntitiesAsIds(entitiesIds: List<URI>): List<URI> {
        if (entitiesIds.isEmpty()) {
            return emptyList()
        }

        val query =
            """
            select entity_id 
            from entity_payload
            where entity_id in (:entities_ids)
            and deleted_at is null
            """.trimIndent()

        return databaseClient
            .sql(query)
            .bind("entities_ids", entitiesIds)
            .allToMappedList { toUri(it["entity_id"]) }
    }
}
