package com.egm.stellio.search.scope

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.common.config.SearchProperties
import com.egm.stellio.search.common.util.allToMappedList
import com.egm.stellio.search.common.util.execute
import com.egm.stellio.search.common.util.oneToResult
import com.egm.stellio.search.common.util.toList
import com.egm.stellio.search.common.util.toOptionalList
import com.egm.stellio.search.common.util.toOptionalZonedDateTime
import com.egm.stellio.search.common.util.toUri
import com.egm.stellio.search.common.util.toZonedDateTime
import com.egm.stellio.search.entity.model.Attribute.AttributeValueType
import com.egm.stellio.search.entity.model.AttributeOperationResult
import com.egm.stellio.search.entity.model.FailedAttributeOperationResult
import com.egm.stellio.search.entity.model.OperationStatus
import com.egm.stellio.search.entity.model.OperationType
import com.egm.stellio.search.entity.model.SucceededAttributeOperationResult
import com.egm.stellio.search.temporal.model.AttributeInstance.TemporalProperty
import com.egm.stellio.search.temporal.model.TemporalEntitiesQuery
import com.egm.stellio.search.temporal.model.TemporalQuery
import com.egm.stellio.search.temporal.util.TemporalRepresentation
import com.egm.stellio.search.temporal.util.WHOLE_TIME_RANGE_DURATION
import com.egm.stellio.search.temporal.util.composeAggregationSelectClause
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.ExpandedAttributeInstances
import com.egm.stellio.shared.model.JSONLD_VALUE_KW
import com.egm.stellio.shared.model.NGSILD_SCOPE_IRI
import com.egm.stellio.shared.model.NgsiLdEntity
import com.egm.stellio.shared.model.OperationNotSupportedException
import com.egm.stellio.shared.model.Scope
import com.egm.stellio.shared.model.getScopes
import com.egm.stellio.shared.util.ErrorMessages.Scope.SCOPE_DOES_NOT_EXIST_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Scope.unrecognizedOperationTypeMessage
import com.egm.stellio.shared.util.ErrorMessages.Temporal.INCONSISTENT_VALUES_IN_AGGREGATION_MESSAGE
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.escapeSingleQuotes
import com.egm.stellio.shared.util.getSubFromSecurityContext
import com.egm.stellio.shared.util.ngsiLdDateTime
import io.r2dbc.postgresql.codec.Json
import org.springframework.r2dbc.core.DatabaseClient
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.net.URI
import java.time.ZonedDateTime

@Service
class ScopeService(
    private val databaseClient: DatabaseClient,
    private val searchProperties: SearchProperties,
    private val authorizationService: AuthorizationService
) {

    @Transactional
    suspend fun create(
        ngsiLdEntity: NgsiLdEntity,
        createdAt: ZonedDateTime
    ): Either<APIException, Unit> = either {
        if (!ngsiLdEntity.scopes.isNullOrEmpty()) {
            addHistoryEntry(
                ngsiLdEntity.id,
                ngsiLdEntity.scopes!!,
                TemporalProperty.CREATED_AT,
                createdAt
            ).bind()
            authorizationService.createScopesOwnerRights(ngsiLdEntity.scopes!!).bind()
        }
    }

    @Transactional
    suspend fun addHistoryEntry(
        entityId: URI,
        scopes: List<Scope>,
        temporalProperty: TemporalProperty,
        createdAt: ZonedDateTime
    ): Either<APIException, Unit> =
        databaseClient.sql(
            """
            INSERT INTO scope_history (entity_id, value, time, time_property, sub)
            VALUES (:entity_id, array_to_json(:value), :time, :time_property, :sub)
            """.trimIndent()
        )
            .bind("entity_id", entityId)
            .bind("value", scopes.toTypedArray())
            .bind("time", createdAt)
            .bind("time_property", temporalProperty.toString())
            .bind("sub", getSubFromSecurityContext())
            .execute()

    @Transactional
    suspend fun retrieve(entityId: URI): Either<APIException, List<String>?> =
        databaseClient.sql(
            """
            SELECT scopes
            FROM entity_payload
            WHERE entity_id = :entity_id
            """.trimIndent()
        )
            .bind("entity_id", entityId)
            .oneToResult { toOptionalList(it["scopes"]) }

    suspend fun retrieveHistory(
        entitiesIds: List<URI>,
        temporalEntitiesQuery: TemporalEntitiesQuery,
        origin: ZonedDateTime? = null,
        fetchLimit: Long = temporalEntitiesQuery.temporalQuery.instanceLimit.toLong()
    ): Either<APIException, List<ScopeInstanceResult>> {
        val temporalQuery = temporalEntitiesQuery.temporalQuery
        val sqlQueryBuilder = StringBuilder()

        sqlQueryBuilder.append(composeSearchSelectStatement(temporalEntitiesQuery, origin))

        sqlQueryBuilder.append(
            """
            FROM scope_history
            WHERE entity_id = entities.entity_id
            AND time_property = :time_property                    
            """.trimIndent()
        )

        when (temporalQuery.timerel) {
            TemporalQuery.Timerel.BEFORE -> sqlQueryBuilder.append(" AND time < '${temporalQuery.timeAt}'")
            TemporalQuery.Timerel.AFTER -> sqlQueryBuilder.append(" AND time >= '${temporalQuery.timeAt}'")
            TemporalQuery.Timerel.BETWEEN -> sqlQueryBuilder.append(
                " AND time >= '${temporalQuery.timeAt}' AND time < '${temporalQuery.endTimeAt}'"
            )
            null -> Unit
        }

        if (temporalEntitiesQuery.isAggregatedWithDefinedDuration())
            sqlQueryBuilder.append(" GROUP BY entity_id, start")
        else if (temporalEntitiesQuery.temporalRepresentation == TemporalRepresentation.AGGREGATED_VALUES)
            sqlQueryBuilder.append(" GROUP BY entity_id")
        if (temporalQuery.hasLastN())
            // in order to get first or last instances, need to order by time
            sqlQueryBuilder.append(" ORDER BY start DESC")
        else sqlQueryBuilder.append(" ORDER BY start ASC")

        sqlQueryBuilder.append(" LIMIT $fetchLimit OFFSET ${temporalQuery.offsetN}")

        // Paginate scope independently for each entity, just like other Attributes.
        val query = """
            SELECT history.*
            FROM unnest(:entities_ids::text[]) AS entities(entity_id)
            JOIN LATERAL ($sqlQueryBuilder) history ON true
        """.trimIndent()
        return databaseClient.sql(query)
            .bind("entities_ids", entitiesIds.map { it.toString() }.toTypedArray())
            .bind("time_property", temporalEntitiesQuery.temporalQuery.timeproperty.toString())
            .runCatching {
                this.allToMappedList { rowToScopeInstanceResult(it, temporalEntitiesQuery) }
            }.fold(
                { it.right() },
                { OperationNotSupportedException(INCONSISTENT_VALUES_IN_AGGREGATION_MESSAGE).left() }
            )
    }

    private fun composeSearchSelectStatement(
        temporalEntitiesQuery: TemporalEntitiesQuery,
        origin: ZonedDateTime?
    ): String = when {
        temporalEntitiesQuery.temporalRepresentation == TemporalRepresentation.AGGREGATED_VALUES -> {
            val temporalQuery = temporalEntitiesQuery.temporalQuery
            val aggrPeriodDuration = temporalQuery.aggrPeriodDuration
            val allAggregates = temporalQuery.aggrMethods?.composeAggregationSelectClause(AttributeValueType.ARRAY)
            // if retrieving a temporal entity, origin is calculated beforehand as timeAt is optional in this case
            // if querying temporal entities, timeAt is mandatory and will be used if origin is null
            if (aggrPeriodDuration != WHOLE_TIME_RANGE_DURATION) {
                val computedOrigin = origin ?: temporalQuery.timeAt
                val escapedAggrPeriodDuration = aggrPeriodDuration!!.escapeSingleQuotes()
                """
                SELECT entity_id,
                   public.time_bucket('$escapedAggrPeriodDuration', time, '${searchProperties.timezoneForTimeBuckets}', TIMESTAMPTZ '${computedOrigin!!}') as start,
                   $allAggregates
                """
            } else
                "SELECT entity_id, min(time) as start, max(time) as end, $allAggregates "
        }
        temporalEntitiesQuery.temporalQuery.timeproperty == TemporalProperty.OBSERVED_AT -> {
            """
                SELECT entity_id, ARRAY(SELECT jsonb_array_elements_text(value)) as value, time as start
            """
        }
        else -> {
            """
                SELECT entity_id, ARRAY(SELECT jsonb_array_elements_text(value)) as value, time as start, sub
            """
        }
    }

    suspend fun selectOldestDate(entityId: URI, timeproperty: TemporalProperty): ZonedDateTime? =
        databaseClient
            .sql(
                """
                SELECT min(time)
                FROM scope_history
                WHERE entity_id = :entity_id
                AND time_property = :time_property
                """.trimIndent()
            )
            .bind("entity_id", entityId)
            .bind("time_property", timeproperty.name)
            .oneToResult { toOptionalZonedDateTime(it["first"]) }
            .getOrNull()

    private fun rowToScopeInstanceResult(
        row: Map<String, Any>,
        temporalEntitiesQuery: TemporalEntitiesQuery
    ): ScopeInstanceResult =
        when (temporalEntitiesQuery.temporalRepresentation) {
            TemporalRepresentation.AGGREGATED_VALUES -> {
                val startDateTime = toZonedDateTime(row["start"])
                val endDateTime =
                    if (!temporalEntitiesQuery.isAggregatedWithDefinedDuration())
                        toZonedDateTime(row["end"])
                    else
                        startDateTime.plus(temporalEntitiesQuery.computeAggrPeriodDuration())
                // in a row, there is the result for each requested aggregation method
                val values = temporalEntitiesQuery.temporalQuery.aggrMethods!!.map {
                    val value = row["${it.method}_value"] ?: ""
                    AggregatedScopeInstanceResult.AggregateResult(it, value, startDateTime, endDateTime)
                }
                AggregatedScopeInstanceResult(
                    entityId = toUri(row["entity_id"]),
                    values = values
                )
            }
            TemporalRepresentation.TEMPORAL_VALUES -> {
                SimplifiedScopeInstanceResult(
                    entityId = toUri(row["entity_id"]),
                    scopes = toList(row["value"]),
                    time = toZonedDateTime(row["start"])
                )
            }
            else -> {
                FullScopeInstanceResult(
                    entityId = toUri(row["entity_id"]),
                    scopes = toList(row["value"]),
                    time = toZonedDateTime(row["start"]),
                    timeproperty = temporalEntitiesQuery.temporalQuery.timeproperty.propertyName,
                    sub = row["sub"] as? String
                )
            }
        }

    @Transactional
    suspend fun update(
        entityId: URI,
        expandedAttributeInstances: ExpandedAttributeInstances,
        modifiedAt: ZonedDateTime,
        operationType: OperationType
    ): Either<APIException, AttributeOperationResult> = either {
        val scopes = mapOf(NGSILD_SCOPE_IRI to expandedAttributeInstances).getScopes()!!.distinct()
        val currentScopes = retrieve(entityId).bind()

        if (operationType == OperationType.UPDATE_ATTRIBUTES && currentScopes == null)
            return@either FailedAttributeOperationResult(
                attributeName = NGSILD_SCOPE_IRI,
                operationStatus = OperationStatus.FAILED,
                errorMessage = SCOPE_DOES_NOT_EXIST_MESSAGE
            )

        val (updatedScopes, operationResult) = when (operationType) {
            OperationType.UPDATE_ATTRIBUTES,
            OperationType.APPEND_ATTRIBUTES_OVERWRITE_ALLOWED,
            OperationType.MERGE_ENTITY_OVERWRITE_ALLOWED ->
                Pair(scopes, performReplace(entityId, scopes, modifiedAt).bind())
            OperationType.APPEND_ATTRIBUTES, OperationType.MERGE_ENTITY ->
                performAppend(entityId, scopes, modifiedAt).bind()
            else -> return@either FailedAttributeOperationResult(
                attributeName = NGSILD_SCOPE_IRI,
                operationStatus = OperationStatus.FAILED,
                errorMessage = unrecognizedOperationTypeMessage(operationType.toString())
            )
        }

        val temporalPropertyToAdd =
            if (currentScopes == null) TemporalProperty.CREATED_AT
            else TemporalProperty.MODIFIED_AT
        addHistoryEntry(entityId, updatedScopes, temporalPropertyToAdd, modifiedAt).bind()
        if (temporalPropertyToAdd == TemporalProperty.MODIFIED_AT)
            // as stated in TS 104 175 §5.3.2.5: In case the Temporal Representation of the Scope is updated as the
            // result of a change from the Core API, the observedAt sub-Property should be set as a copy of the
            // modifiedAt sub-Property
            addHistoryEntry(entityId, updatedScopes, TemporalProperty.OBSERVED_AT, modifiedAt).bind()
        authorizationService.createScopesOwnerRights(updatedScopes).bind()
        operationResult
    }

    companion object {
        /**
         * Computes the scopes an entity will have after an update, following the same rules as the update function
         */
        fun computeUpdatedScopes(
            currentScopes: List<Scope>?,
            expandedAttributeInstances: ExpandedAttributeInstances,
            operationType: OperationType
        ): List<Scope>? {
            // invalid scopes are left to the update function to report
            val scopes = mapOf(NGSILD_SCOPE_IRI to expandedAttributeInstances).getScopes()?.distinct()
                ?: return currentScopes
            return when (operationType) {
                OperationType.UPDATE_ATTRIBUTES -> currentScopes?.let { scopes }
                OperationType.APPEND_ATTRIBUTES_OVERWRITE_ALLOWED,
                OperationType.MERGE_ENTITY_OVERWRITE_ALLOWED -> scopes
                OperationType.APPEND_ATTRIBUTES, OperationType.MERGE_ENTITY ->
                    currentScopes.orEmpty().union(scopes).toList()
                else -> currentScopes
            }
        }
    }

    @Transactional
    internal suspend fun performReplace(
        entityId: URI,
        scopes: List<Scope>,
        modifiedAt: ZonedDateTime
    ): Either<APIException, SucceededAttributeOperationResult> = either {
        val scopeValue = scopes.map { mapOf(JSONLD_VALUE_KW to it) }
        val patch = mapOf(NGSILD_SCOPE_IRI to scopeValue)
        databaseClient.sql(
            """
            UPDATE entity_payload
            SET scopes = :scopes,
                modified_at = :modified_at,
                payload = (payload || :patch::jsonb)
            WHERE entity_id = :entity_id
            """.trimIndent()
        )
            .bind("entity_id", entityId)
            .bind("scopes", scopes.toTypedArray())
            .bind("modified_at", modifiedAt)
            .bind("patch", Json.of(serializeObject(patch)))
            .execute()
            .map {
                SucceededAttributeOperationResult(
                    attributeName = NGSILD_SCOPE_IRI,
                    operationStatus = OperationStatus.CREATED,
                    newExpandedValue = mapOf(NGSILD_SCOPE_IRI to scopes.map { mapOf(JSONLD_VALUE_KW to it) })
                )
            }.bind()
    }

    @Transactional
    internal suspend fun performAppend(
        entityId: URI,
        newScopes: List<Scope>,
        modifiedAt: ZonedDateTime
    ): Either<APIException, Pair<List<Scope>, SucceededAttributeOperationResult>> = either {
        val unionExpr = """
            COALESCE(scopes, '{}') || COALESCE(
                (
                    SELECT array_agg(ns ORDER BY ord)
                    FROM unnest(:new_scopes::text[]) WITH ORDINALITY AS u(ns, ord)
                    WHERE ns <> ALL (COALESCE(scopes, '{}'))
                ),
                '{}'::text[]
            )
        """.trimIndent()

        databaseClient.sql(
            """
            UPDATE entity_payload
            SET scopes = $unionExpr,
                modified_at = :modified_at,
                payload = payload || jsonb_build_object(
                    '$NGSILD_SCOPE_IRI',
                    (
                        SELECT jsonb_agg(jsonb_build_object('$JSONLD_VALUE_KW', s.value) ORDER BY s.ord)
                        FROM unnest($unionExpr) WITH ORDINALITY AS s(value, ord)
                    )
                )
            WHERE entity_id = :entity_id
            RETURNING scopes
            """.trimIndent()
        )
            .bind("entity_id", entityId)
            .bind("modified_at", modifiedAt)
            .bind("new_scopes", newScopes.toTypedArray())
            .oneToResult { row -> toList<Scope>(row["scopes"]) }
            .map { updatedScopes ->
                Pair(
                    updatedScopes,
                    SucceededAttributeOperationResult(
                        attributeName = NGSILD_SCOPE_IRI,
                        operationStatus = OperationStatus.CREATED,
                        newExpandedValue = mapOf(
                            NGSILD_SCOPE_IRI to updatedScopes.map { mapOf(JSONLD_VALUE_KW to it) }
                        )
                    )
                )
            }.bind()
    }

    @Transactional
    suspend fun replace(
        ngsiLdEntity: NgsiLdEntity,
        createdAt: ZonedDateTime
    ): Either<APIException, Unit> = either {
        create(ngsiLdEntity, createdAt).bind()
    }

    @Transactional
    suspend fun delete(entityId: URI): Either<APIException, List<AttributeOperationResult>> = either {
        databaseClient.sql(
            """
            UPDATE entity_payload
            SET scopes = null,
                payload = payload - '$NGSILD_SCOPE_IRI'
            WHERE entity_id = :entity_id
            """.trimIndent()
        )
            .bind("entity_id", entityId)
            .execute()
            .bind()

        addHistoryEntry(
            entityId,
            emptyList(),
            TemporalProperty.DELETED_AT,
            ngsiLdDateTime()
        ).bind()

        listOf(
            SucceededAttributeOperationResult(
                NGSILD_SCOPE_IRI,
                null,
                OperationStatus.DELETED,
                mapOf(NGSILD_SCOPE_IRI to listOf())
            )
        )
    }

    @Transactional
    suspend fun permanentlyDelete(entityId: URI, modifiedAt: ZonedDateTime): Either<APIException, Unit> = either {
        databaseClient.sql(
            """
            DELETE FROM scope_history
            WHERE entity_id = :entity_id
            """.trimIndent()
        )
            .bind("entity_id", entityId)
            .execute()
            .bind()

        databaseClient.sql(
            """
            UPDATE entity_payload
            SET scopes = null,
                modified_at = :modified_at,
                payload = payload - '$NGSILD_SCOPE_IRI'
            WHERE entity_id = :entity_id
            """.trimIndent()
        )
            .bind("entity_id", entityId)
            .bind("modified_at", modifiedAt)
            .execute()
            .bind()
    }
}
