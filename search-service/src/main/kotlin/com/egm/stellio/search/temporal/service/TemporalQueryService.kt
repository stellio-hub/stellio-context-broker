package com.egm.stellio.search.temporal.service

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.left
import arrow.core.raise.either
import arrow.core.right
import com.egm.stellio.search.authorization.permission.service.AuthorizationService
import com.egm.stellio.search.entity.model.Attribute
import com.egm.stellio.search.entity.service.EntityAttributeService
import com.egm.stellio.search.entity.service.EntityQueryService
import com.egm.stellio.search.scope.ScopeService
import com.egm.stellio.search.temporal.model.EntityTemporalResult
import com.egm.stellio.search.temporal.model.TemporalEntitiesQuery
import com.egm.stellio.search.temporal.model.TemporalQuery
import com.egm.stellio.search.temporal.util.AttributesWithInstances
import com.egm.stellio.search.temporal.util.TemporalEntityBuilder
import com.egm.stellio.search.temporal.util.TemporalRepresentation
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.util.ErrorMessages.Entity.entityOrAttrsNotFoundMessage
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.net.URI
import java.time.ZonedDateTime

@Service
class TemporalQueryService(
    private val entityQueryService: EntityQueryService,
    private val scopeService: ScopeService,
    private val attributeInstanceService: AttributeInstanceService,
    private val entityAttributeService: EntityAttributeService,
    private val authorizationService: AuthorizationService,
    private val applicationProperties: ApplicationProperties
) {

    @Transactional(readOnly = true)
    suspend fun queryTemporalEntity(
        entityId: URI,
        temporalEntitiesQuery: TemporalEntitiesQuery
    ): Either<APIException, Pair<ExpandedEntity, Boolean>> = either {
        val entity = entityQueryService.retrieve(entityId, false).bind()
        authorizationService.userCanReadEntity(entityId).bind()

        val attrs = temporalEntitiesQuery.entitiesQuery.attrs
        val pick = temporalEntitiesQuery.expandedPickOmitAttributes.first
        val omit = temporalEntitiesQuery.expandedPickOmitAttributes.second
        val datasetIds = temporalEntitiesQuery.entitiesQuery.datasetId
        val attributes = entityAttributeService.getForEntity(entityId, attrs.plus(pick), omit, datasetIds, false).let {
            if (it.isEmpty() && attrs.isNotEmpty())
                ResourceNotFoundException(
                    entityOrAttrsNotFoundMessage(entityId, temporalEntitiesQuery.entitiesQuery.attrs)
                ).left()
            else it.right()
        }.bind()

        val origin = calculateOldestTimestamp(entityId, temporalEntitiesQuery, attributes)
        val temporalQuery = temporalEntitiesQuery.temporalQuery
        val fetchLimit = temporalQuery.instanceLimit.toLong() + 1

        val scopeHistory =
            if (temporalEntitiesQuery.includesScope())
                scopeService.retrieveHistory(listOf(entityId), temporalEntitiesQuery, origin, fetchLimit).bind()
            else emptyList()

        val attributesWithMatchingInstances =
            searchInstancesForAttributes(attributes, temporalEntitiesQuery, fetchLimit, origin).bind()

        val hasMore = scopeHistory.size > temporalQuery.instanceLimit ||
            attributesWithMatchingInstances.values.any { it.size > temporalQuery.instanceLimit }

        TemporalEntityBuilder.buildTemporalEntity(
            EntityTemporalResult(
                entity,
                scopeHistory.take(temporalQuery.instanceLimit),
                attributesWithMatchingInstances.pageInstances(temporalQuery)
            ),
            temporalEntitiesQuery,
            applicationProperties.contexts.core
        ) to hasMore
    }

    internal suspend fun calculateOldestTimestamp(
        entityId: URI,
        temporalEntitiesQuery: TemporalEntitiesQuery,
        attributes: List<Attribute>
    ): ZonedDateTime? {
        val temporalQuery = temporalEntitiesQuery.temporalQuery

        // time_bucket has a default origin set to 2000-01-03
        // (see https://docs.timescale.com/api/latest/hyperfunctions/time_bucket/)
        // so we force the default origin to:
        // - timeAt if it is provided
        // - the oldest value if not (timeAt is optional if querying a temporal entity by id)

        return if (temporalEntitiesQuery.temporalRepresentation != TemporalRepresentation.AGGREGATED_VALUES)
            null
        else if (temporalQuery.timeAt != null)
            temporalQuery.timeAt
        else {
            val originForAttributes =
                attributeInstanceService.selectOldestDate(temporalQuery, attributes)

            val originForScope =
                if (temporalEntitiesQuery.includesScope())
                    scopeService.selectOldestDate(entityId, temporalEntitiesQuery.temporalQuery.timeproperty)
                else null

            when {
                originForAttributes == null -> originForScope
                originForScope == null -> originForAttributes
                else -> minOf(originForAttributes, originForScope)
            }
        }
    }

    @Transactional(readOnly = true)
    suspend fun queryTemporalEntities(
        temporalEntitiesQuery: TemporalEntitiesQuery
    ): Either<APIException, Triple<List<ExpandedEntity>, Int, Boolean>> = either {
        temporalEntitiesQuery.entitiesQuery.ordering.collation?.let { entityQueryService.checkCollation(it).bind() }
        val accessRightWithAndFilter = authorizationService.getAccessRightWithClauseAndFilter()
        val entitiesIds = entityQueryService.queryEntities(
            temporalEntitiesQuery.entitiesQuery,
            false,
            accessRightWithAndFilter
        )
        val count = entityQueryService.queryEntitiesCount(
            temporalEntitiesQuery.entitiesQuery,
            false,
            accessRightWithAndFilter
        ).getOrElse { 0 }

        // we can have an empty list of entities with a non-zero count (e.g., offset too high)
        if (entitiesIds.isEmpty())
            return@either Triple(emptyList(), count, false)

        val (pick, omit) = temporalEntitiesQuery.expandedPickOmitAttributes
        val attributes = entityAttributeService.getForEntities(
            entitiesIds,
            temporalEntitiesQuery.entitiesQuery.attrs.plus(pick),
            omit,
            temporalEntitiesQuery.entitiesQuery.datasetId
        )

        val temporalQuery = temporalEntitiesQuery.temporalQuery
        val fetchLimit = temporalQuery.instanceLimit.toLong() + 1
        val scopesHistory =
            if (temporalEntitiesQuery.includesScope())
                scopeService.retrieveHistory(entitiesIds, temporalEntitiesQuery, fetchLimit = fetchLimit)
                    .bind().groupBy { it.entityId }
            else emptyMap()

        val attributesWithMatchingInstances =
            searchInstancesForAttributes(attributes, temporalEntitiesQuery, fetchLimit).bind()

        val attributeInstancesPerEntityAndAttribute =
            attributesWithMatchingInstances.pageInstances(temporalQuery)
                .toList()
                .groupBy {
                    // then, group them by entity
                    it.first.entityId
                }.mapKeys {
                    entityQueryService.retrieve(it.key, false).bind()
                }
                .mapValues {
                    it.value.toMap()
                }
                .toList()
                // the ordering made when searching matching attributes is lost
                // since we are now iterating over the map of attributes with their instances
                .sortedBy { entitiesIds.indexOf(it.first.entityId) }
                .map { (entity, instances) ->
                    val scopePage = scopesHistory[entity.entityId].orEmpty().take(temporalQuery.instanceLimit)
                    EntityTemporalResult(entity, scopePage, instances)
                }

        Triple(
            TemporalEntityBuilder.buildTemporalEntities(
                attributeInstancesPerEntityAndAttribute,
                temporalEntitiesQuery,
                applicationProperties.contexts.core
            ),
            count,
            scopesHistory.values.any { it.size > temporalQuery.instanceLimit } ||
                attributesWithMatchingInstances.values.any { it.size > temporalQuery.instanceLimit }
        )
    }

    private suspend fun searchInstancesForAttributes(
        attributes: List<Attribute>,
        temporalEntitiesQuery: TemporalEntitiesQuery,
        fetchLimit: Long,
        origin: ZonedDateTime? = null
    ): Either<APIException, AttributesWithInstances> = either {
        // split the group according to attribute type as this currently triggers 2 different queries
        // then do one search for each type of attribute (fewer queries for improved performance)
        attributes
            .groupBy {
                it.attributeValueType
            }.mapValues {
                attributeInstanceService.search(temporalEntitiesQuery, it.value, origin, fetchLimit).bind()
            }
            .values
            .flatten()
            .groupBy { attributeInstanceResult ->
                // group them by temporal entity attribute
                attributes.find { attribute ->
                    attribute.id == attributeInstanceResult.attributeUuid
                }!!
            }
    }

    private fun AttributesWithInstances.pageInstances(temporalQuery: TemporalQuery): AttributesWithInstances =
        mapValues { (_, instances) ->
            val page = instances.take(temporalQuery.instanceLimit)
            if (temporalQuery.hasLastN()) page.sortedDescending() else page.sorted()
        }
}
