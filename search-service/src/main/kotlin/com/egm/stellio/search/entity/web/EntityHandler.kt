package com.egm.stellio.search.entity.web

import arrow.core.Either
import arrow.core.getOrElse
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.right
import com.egm.stellio.search.csr.model.NGSILDWarning
import com.egm.stellio.search.csr.model.addWarnings
import com.egm.stellio.search.csr.service.DistributedEntityConsumptionService
import com.egm.stellio.search.csr.service.DistributedEntityProvisionService
import com.egm.stellio.search.csr.util.ContextSourceUtils
import com.egm.stellio.search.entity.service.EntityQueryService
import com.egm.stellio.search.entity.service.EntityService
import com.egm.stellio.search.entity.service.LinkedEntityService
import com.egm.stellio.search.entity.util.composeEntitiesQueryFromGet
import com.egm.stellio.search.entity.util.validateMinimalPurgeEntitiesParameters
import com.egm.stellio.search.entity.util.validateMinimalQueryEntitiesParameters
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.CompactedAttributeInstance
import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.JSONLD_CONTEXT_KW
import com.egm.stellio.shared.model.JSONLD_ID_KW
import com.egm.stellio.shared.model.JSONLD_NONE_KW
import com.egm.stellio.shared.model.NGSILD_ALL_ENTITIES
import com.egm.stellio.shared.model.NGSILD_LOCAL
import com.egm.stellio.shared.model.NgsiLdDataRepresentation.Companion.parseRepresentations
import com.egm.stellio.shared.model.ResourceNotFoundException
import com.egm.stellio.shared.model.applyDatasetView
import com.egm.stellio.shared.model.areTypesInSelection
import com.egm.stellio.shared.model.filterAttributes
import com.egm.stellio.shared.model.filterPickAndOmit
import com.egm.stellio.shared.model.getRootAttributesToOmit
import com.egm.stellio.shared.model.getRootAttributesToPick
import com.egm.stellio.shared.model.getTypeAndValue
import com.egm.stellio.shared.model.toFinalRepresentation
import com.egm.stellio.shared.model.toNgsiLdEntity
import com.egm.stellio.shared.queryparameter.AllowedParameters
import com.egm.stellio.shared.queryparameter.LinkedEntityQuery.Companion.JoinType
import com.egm.stellio.shared.queryparameter.OptionsValue
import com.egm.stellio.shared.queryparameter.QP
import com.egm.stellio.shared.queryparameter.QueryParameter
import com.egm.stellio.shared.util.ConciseRepresentationUtils.normalizeAttributeFragment
import com.egm.stellio.shared.util.ConciseRepresentationUtils.normalizeEntityFragment
import com.egm.stellio.shared.util.ErrorMessages.Entity.ENTITY_ID_MISMATCH_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Entity.attributeNotFoundMessage
import com.egm.stellio.shared.util.ErrorMessages.Entity.entityNotFoundMessage
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.FLAT_JOIN_NOT_ALLOWED_ON_ATTRIBUTE_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.ORDER_BY_WITH_MATCHING_CSR_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidDateParameterMessage
import com.egm.stellio.shared.util.GEO_JSON_CONTENT_TYPE
import com.egm.stellio.shared.util.JSON_LD_CONTENT_TYPE
import com.egm.stellio.shared.util.JSON_MERGE_PATCH_CONTENT_TYPE
import com.egm.stellio.shared.util.JsonLdUtils.compactEntities
import com.egm.stellio.shared.util.JsonLdUtils.compactEntity
import com.egm.stellio.shared.util.JsonLdUtils.compactTerm
import com.egm.stellio.shared.util.JsonLdUtils.expandAttribute
import com.egm.stellio.shared.util.JsonLdUtils.expandAttributes
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdEntity
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdTerm
import com.egm.stellio.shared.util.JsonUtils.deserializeValue
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.buildQueryResponse
import com.egm.stellio.shared.util.checkNameIsNgsiLdSupported
import com.egm.stellio.shared.util.extractPayloadAndContexts
import com.egm.stellio.shared.util.getApplicableMediaType
import com.egm.stellio.shared.util.getContextFromLinkHeaderOrDefault
import com.egm.stellio.shared.util.mapper
import com.egm.stellio.shared.util.parseAttrsParameter
import com.egm.stellio.shared.util.parseTimeParameter
import com.egm.stellio.shared.util.parseTypeSelection
import com.egm.stellio.shared.util.prepareGetSuccessResponseHeaders
import com.egm.stellio.shared.util.toUri
import com.egm.stellio.shared.web.BaseHandler
import kotlinx.coroutines.reactive.awaitFirst
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.http.MediaType.APPLICATION_JSON_VALUE
import org.springframework.http.ResponseEntity
import org.springframework.util.MultiValueMap
import org.springframework.validation.annotation.Validated
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import reactor.core.publisher.Mono
import java.net.URI

@RestController
@RequestMapping("/ngsi-ld/v1/entities")
@Validated
class EntityHandler(
    private val applicationProperties: ApplicationProperties,
    private val entityService: EntityService,
    private val entityQueryService: EntityQueryService,
    private val distributedEntityConsumptionService: DistributedEntityConsumptionService,
    private val distributedEntityProvisionService: DistributedEntityProvisionService,
    private val linkedEntityService: LinkedEntityService
) : BaseHandler() {

    /**
     * Implements TS 104 176 §7.2.3.2 - Create Entity
     */
    @PostMapping(consumes = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun create(
        @RequestHeader httpHeaders: HttpHeaders,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters(implemented = [QueryParameter.LOCAL], notImplemented = [QueryParameter.VIA])
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val (body, contexts) =
            extractPayloadAndContexts(requestBody, httpHeaders, applicationProperties.contexts.core).bind()

        val expandedEntity = expandJsonLdEntity(normalizeEntityFragment(body), contexts)
        expandedEntity.toNgsiLdEntity().bind()
        val entityId = expandedEntity.id

        val (result, remainingEntity) =
            if (queryParams.getFirst(QP.LOCAL.key)?.toBoolean() != false) {
                distributedEntityProvisionService
                    .distributeCreateEntity(expandedEntity, contexts)
            } else BatchOperationResult() to expandedEntity

        if (remainingEntity != null) {
            result.addEither(
                either {
                    val ngsiLdEntity = remainingEntity.toNgsiLdEntity().bind()
                    entityService.createEntity(ngsiLdEntity, remainingEntity).bind()
                },
                entityId,
                null
            )
        }

        result.toNonBatchEndpointResponse(entityId, HttpStatus.CREATED, addLocation = true)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.3.3.2 - Merge Entity
     */
    @PatchMapping("/{entityId}", consumes = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun merge(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @AllowedParameters(
            implemented = [QP.OBSERVED_AT, QP.TYPE],
            notImplemented = [QP.FORMAT, QP.OPTIONS, QP.LANG, QP.LOCAL, QP.VIA]
        )
        @RequestParam queryParams: MultiValueMap<String, String>,
        @RequestBody requestBody: Mono<String>
    ): ResponseEntity<*> = either {
        val (body, contexts) =
            extractPayloadAndContexts(requestBody, httpHeaders, applicationProperties.contexts.core).bind()
        checkLocalEntityTypes(entityId, queryParams, contexts).bind()
        val observedAt = queryParams.getFirst(QueryParameter.OBSERVED_AT.key)
            ?.parseTimeParameter(invalidDateParameterMessage(QP.OBSERVED_AT.key))
            ?.getOrElse { return@either BadRequestDataException(it).left().bind<ResponseEntity<*>>() }
        val expandedAttributes = expandAttributes(normalizeEntityFragment(body), contexts)

        val updateResult = entityService.mergeEntity(entityId, expandedAttributes, observedAt).bind()

        if (updateResult.notUpdated.isEmpty())
            ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
        else
            ResponseEntity.status(HttpStatus.MULTI_STATUS).body(updateResult)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.3.3.3 - Replace Entity
     */
    @PutMapping("/{entityId}", consumes = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun replace(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters(implemented = [QP.LOCAL, QP.TYPE], notImplemented = [QP.VIA])
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val (body, contexts) =
            extractPayloadAndContexts(requestBody, httpHeaders, applicationProperties.contexts.core).bind()
        val expandedEntity = expandJsonLdEntity(normalizeEntityFragment(body), contexts)

        if (expandedEntity.id != entityId)
            BadRequestDataException(ENTITY_ID_MISMATCH_MESSAGE).left().bind<ResponseEntity<*>>()

        val (result, remainingEntity) =
            if (queryParams.getFirst(QP.LOCAL.key)?.toBoolean() != true) {
                distributedEntityProvisionService.distributeReplaceEntity(expandedEntity, contexts, queryParams)
            } else BatchOperationResult() to expandedEntity

        if (remainingEntity != null) {
            result.addEither(
                either {
                    checkLocalEntityTypes(entityId, queryParams, contexts).bind()
                    val ngsiLdEntity = remainingEntity.toNgsiLdEntity().bind()
                    entityService.replaceEntity(
                        entityId,
                        ngsiLdEntity,
                        expandedEntity
                    ).bind()
                },
                entityId
            )
        }

        result.toNonBatchEndpointResponse(entityId, HttpStatus.NO_CONTENT)
    }
        .fold(
            { it.toErrorResponse() },
            { it }
        )

    /**
     * Implements TS 104 176 §7.2.3.1 - Query Entities
     */
    @GetMapping(produces = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE, GEO_JSON_CONTENT_TYPE])
    suspend fun getEntities(
        @RequestHeader httpHeaders: HttpHeaders,
        @AllowedParameters(
            implemented = [
                QP.OPTIONS, QP.FORMAT, QP.COUNT, QP.OFFSET, QP.LIMIT, QP.ID, QP.TYPE, QP.ID_PATTERN, QP.ATTRS, QP.Q,
                QP.GEOMETRY, QP.GEOREL, QP.COORDINATES, QP.GEOPROPERTY, QP.GEOMETRY_PROPERTY,
                QP.LANG, QP.SCOPEQ, QP.CONTAINED_BY, QP.JOIN, QP.JOIN_LEVEL, QP.DATASET_ID, QP.LOCAL, QP.PICK, QP.OMIT,
                QP.ORDER_BY, QP.JSON_KEYS, QP.EXPAND_VALUES
            ],
            notImplemented = [
                QP.CSF, QP.ENTITY_MAP, QP.VIA,
                QP.COLLATION, QP.ORDER_FROM, QP.ORDER_GEOMETRY
            ]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val mediaType = getApplicableMediaType(httpHeaders).bind()
        val ngsiLdDataRepresentation = parseRepresentations(queryParams, mediaType).bind()

        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        val entitiesQuery = composeEntitiesQueryFromGet(applicationProperties.pagination, queryParams, contexts).bind()
            .validateMinimalQueryEntitiesParameters().bind()
        // TS 104 175 §10.4.3.4: the execution is only distributed when some CSRs match the query
        ensure(
            entitiesQuery.local || entitiesQuery.ordering.orderBy.isEmpty() ||
                !distributedEntityConsumptionService.hasMatchingCSRsForQuery(entitiesQuery)
        ) { BadRequestDataException(ORDER_BY_WITH_MATCHING_CSR_MESSAGE) }

        val (localEntities, localCount) = either {
            val (expandedEntities, count) = entityQueryService.queryEntities(entitiesQuery).bind()

            val filteredEntities = expandedEntities.filterAttributes(entitiesQuery.attrs)
                .applyDatasetView(entitiesQuery.datasetId)
            val compactedEntities = compactEntities(filteredEntities, contexts)

            Pair(compactedEntities, count)
        }.bind()

        val (warnings, entities, count) =
            if (!entitiesQuery.local) {
                val (queryWarnings, remoteEntitiesWithCSR, remoteCounts) =
                    distributedEntityConsumptionService.distributeQueryEntitiesOperation(
                        entitiesQuery,
                        httpHeaders,
                        queryParams
                    )
                val maxCount = (remoteCounts + localCount).maxBy { it ?: 0 } ?: 0
                val (warnings, mergedEntities) = ContextSourceUtils.mergeEntitiesLists(
                    localEntities,
                    remoteEntitiesWithCSR
                ).toPair().let { (mergeWarnings, mergedEntities) ->
                    val warnings = mergeWarnings?.let { queryWarnings + it } ?: queryWarnings
                    warnings to (mergedEntities ?: emptyList())
                }
                Triple(warnings, mergedEntities, maxCount)
            } else Triple(emptyList(), localEntities, localCount)

        val (finalEntities, linkedEntitiesWarnings) = entities.filterPickAndOmit(
            entitiesQuery.pick.getRootAttributesToPick(),
            entitiesQuery.omit.getRootAttributesToOmit()
        ).let {
            linkedEntityService.processLinkedEntities(it, entitiesQuery, httpHeaders).bind()
        }

        buildQueryResponse(
            finalEntities.toFinalRepresentation(ngsiLdDataRepresentation),
            count,
            "/ngsi-ld/v1/entities",
            entitiesQuery.paginationQuery,
            queryParams,
            mediaType,
            contexts
        ).addWarnings(warnings + linkedEntitiesWarnings)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.3.3.1 - Retrieve Entity
     */
    @GetMapping("/{entityId}", produces = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE, GEO_JSON_CONTENT_TYPE])
    suspend fun getByURI(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @AllowedParameters(
            implemented = [
                QP.OPTIONS, QP.FORMAT, QP.TYPE, QP.ATTRS, QP.GEOMETRY_PROPERTY,
                QP.LANG, QP.CONTAINED_BY, QP.JOIN, QP.JOIN_LEVEL, QP.DATASET_ID, QP.PICK, QP.OMIT, QP.LOCAL
            ],
            notImplemented = [QP.ENTITY_MAP, QP.VIA]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val mediaType = getApplicableMediaType(httpHeaders).bind()
        val ngsiLdDataRepresentation = parseRepresentations(queryParams, mediaType).bind()

        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        val entitiesQuery = composeEntitiesQueryFromGet(applicationProperties.pagination, queryParams, contexts).bind()

        val localEntity = either {
            val expandedEntity = entityQueryService.queryEntity(entityId).bind()
            entitiesQuery.typeSelection?.let {
                ensure(areTypesInSelection(expandedEntity.types, it)) {
                    ResourceNotFoundException(entityNotFoundMessage(entityId))
                }
            }
            expandedEntity.checkContainsAnyOf(entitiesQuery.attrs).bind()

            val filteredExpandedEntity = expandedEntity.filterAttributes(entitiesQuery.attrs)
                .applyDatasetView(entitiesQuery.datasetId)

            compactEntity(filteredExpandedEntity, contexts)
        }

        val (entity, warnings) =
            if (!entitiesQuery.local) {
                val (warnings, remoteEntitiesWithCSR) =
                    distributedEntityConsumptionService.distributeRetrieveEntityOperation(
                        entityId,
                        entitiesQuery,
                        httpHeaders,
                        queryParams
                    ).let { (warnings, it) -> warnings.toMutableList() to it }
                val (mergeWarnings, mergedEntity) = ContextSourceUtils.mergeEntities(
                    localEntity.getOrNull(),
                    remoteEntitiesWithCSR
                ).toPair()

                mergeWarnings?.let { warnings.addAll(it) }
                mergedEntity to warnings.toList()
            } else localEntity.getOrNull() to emptyList()

        if (entity == null) {
            val localError = localEntity.leftOrNull()
            return localError!!.toErrorResponse().addWarnings(warnings)
        }

        val (finalEntities, linkedEntitiesWarnings) = entity.filterPickAndOmit(
            entitiesQuery.pick.getRootAttributesToPick(),
            entitiesQuery.omit.getRootAttributesToOmit()
        ).bind()
            .let {
                linkedEntityService.processLinkedEntities(it, entitiesQuery, httpHeaders).bind()
            }

        prepareGetSuccessResponseHeaders(mediaType, contexts)
            .let {
                // TS 104 175 §7.7.3: a flattened retrieval always answers an array of Entities
                val body = if (finalEntities.size == 1 && entitiesQuery.linkedEntityQuery?.join != JoinType.FLAT)
                    serializeObject(finalEntities[0].toFinalRepresentation(ngsiLdDataRepresentation))
                else
                    serializeObject(finalEntities.toFinalRepresentation(ngsiLdDataRepresentation))
                it.body(body)
            }
            .addWarnings(warnings + linkedEntitiesWarnings)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.3.3.4 - Delete Entity
     */
    @DeleteMapping("/{entityId}")
    suspend fun delete(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @AllowedParameters(implemented = [QP.LOCAL, QP.TYPE], notImplemented = [QP.VIA])
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        val result = if (queryParams.getFirst(QP.LOCAL.key)?.toBoolean() != true) {
            distributedEntityProvisionService.distributeDeleteEntity(entityId, queryParams)
        } else BatchOperationResult()

        result.addEither(
            either {
                checkLocalEntityTypes(entityId, queryParams, contexts).bind()
                entityService.deleteEntity(entityId).bind()
            },
            entityId,
            null
        )

        result.toNonBatchEndpointResponse(entityId, HttpStatus.NO_CONTENT)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.2.3.3 - Purge Entities
     */
    @DeleteMapping
    suspend fun purge(
        @RequestHeader httpHeaders: HttpHeaders,
        @AllowedParameters(
            implemented = [
                QP.ID, QP.TYPE, QP.ID_PATTERN, QP.Q, QP.SCOPEQ,
                QP.GEOREL, QP.GEOMETRY, QP.COORDINATES, QP.GEOPROPERTY, QP.GEOMETRY_PROPERTY,
                QP.KEEP, QP.DROP, QP.LOCAL
            ],
            notImplemented = [QP.VIA]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        val entitiesQuery = composeEntitiesQueryFromGet(applicationProperties.pagination, queryParams, contexts).bind()

        val keep = parseAttrsParameter(queryParams.getFirst(QP.KEEP.key), contexts).bind()
        val drop = parseAttrsParameter(queryParams.getFirst(QP.DROP.key), contexts).bind()

        entitiesQuery.validateMinimalPurgeEntitiesParameters(keep, drop).bind()

        val result = if (!entitiesQuery.local) {
            distributedEntityProvisionService.distributePurgeEntities(httpHeaders, entitiesQuery, queryParams).bind()
        } else BatchOperationResult()

        entityService.purgeEntities(entitiesQuery, keep, drop).fold({
            result.addEither(it.left(), NGSILD_ALL_ENTITIES, NGSILD_LOCAL)
        }, {
            if (it.errors.isNotEmpty())
                result.errors += it.errors
            else result.success += NGSILD_LOCAL
        })

        if (result.errors.isEmpty())
            ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
        else
            ResponseEntity.status(HttpStatus.MULTI_STATUS).body(result)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.4.3.1 - Append Entity Attributes
     *
     */
    @PostMapping("/{entityId}/attrs", consumes = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun appendEntityAttributes(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters(
            implemented = [QP.OPTIONS, QP.TYPE],
            notImplemented = [QP.LOCAL, QP.VIA]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val options = queryParams.getFirst(QueryParameter.OPTIONS.key)
        val disallowOverwrite = options?.let { it == OptionsValue.NO_OVERWRITE.value } ?: false

        val (body, contexts) =
            extractPayloadAndContexts(requestBody, httpHeaders, applicationProperties.contexts.core).bind()
        checkLocalEntityTypes(entityId, queryParams, contexts).bind()
        val expandedAttributes = expandAttributes(normalizeEntityFragment(body), contexts)

        val updateResult = entityService.appendAttributes(
            entityId,
            expandedAttributes,
            disallowOverwrite
        ).bind()

        if (updateResult.notUpdated.isEmpty())
            ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
        else
            ResponseEntity.status(HttpStatus.MULTI_STATUS).body(updateResult)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.4.3.2 - Update Entity Attributes
     *
     */
    @PatchMapping(
        "/{entityId}/attrs",
        consumes = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE, JSON_MERGE_PATCH_CONTENT_TYPE]
    )
    suspend fun updateEntityAttributes(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters(implemented = [QP.TYPE], notImplemented = [QP.LOCAL, QP.VIA])
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val (body, contexts) =
            extractPayloadAndContexts(requestBody, httpHeaders, applicationProperties.contexts.core).bind()
        checkLocalEntityTypes(entityId, queryParams, contexts).bind()
        val expandedAttributes = expandAttributes(normalizeEntityFragment(body), contexts)

        val updateResult = entityService.updateAttributes(entityId, expandedAttributes).bind()

        if (updateResult.notUpdated.isEmpty())
            ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
        else
            ResponseEntity.status(HttpStatus.MULTI_STATUS).body(updateResult)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.5.3.2 - Partial Attribute Update
     *
     */
    @PatchMapping(
        "/{entityId}/attrs/{attrId}",
        consumes = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE, JSON_MERGE_PATCH_CONTENT_TYPE]
    )
    suspend fun partialAttributeUpdate(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @PathVariable attrId: String,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters(implemented = [QP.TYPE], notImplemented = [QP.LOCAL, QP.VIA])
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        // We expect an NGSI-LD Attribute Fragment which should be a JSON-LD Object (see TS 104 175 §5.4.2)
        val (body, contexts) =
            extractPayloadAndContexts(requestBody, httpHeaders, applicationProperties.contexts.core).bind()
        checkLocalEntityTypes(entityId, queryParams, contexts).bind()

        val expandedAttribute = expandAttribute(attrId, body, contexts)

        entityService.partialUpdateAttribute(entityId, expandedAttribute).bind()
            .let {
                if (it.updated.isEmpty())
                    ResourceNotFoundException(attributeNotFoundMessage(attrId, entityId)).left()
                else
                    ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>().right()
            }.bind()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.5.3.4 - Delete Entity Attribute
     */
    @DeleteMapping("/{entityId}/attrs/{attrId}")
    suspend fun deleteEntityAttribute(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @PathVariable attrId: String,
        @AllowedParameters(
            implemented = [QP.DELETE_ALL, QP.DATASET_ID, QP.TYPE],
            notImplemented = [QP.LOCAL, QP.VIA]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val deleteAll = queryParams.getFirst(QueryParameter.DELETE_ALL.key)?.toBoolean() ?: false
        val datasetId = queryParams.getFirst(QueryParameter.DATASET_ID.key)?.toUri()

        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        checkLocalEntityTypes(entityId, queryParams, contexts).bind()
        val expandedAttrId = expandJsonLdTerm(attrId, contexts)

        entityService.deleteAttribute(
            entityId,
            expandedAttrId,
            datasetId,
            deleteAll
        ).bind()

        ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.5.3.3 - Replace Attribute
     */
    @PutMapping("/{entityId}/attrs/{attrId}")
    suspend fun replaceEntityAttribute(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @PathVariable attrId: String,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters(implemented = [QP.TYPE], notImplemented = [QP.LOCAL, QP.VIA])
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val (body, contexts) =
            extractPayloadAndContexts(requestBody, httpHeaders, applicationProperties.contexts.core).bind()
        checkLocalEntityTypes(entityId, queryParams, contexts).bind()

        val expandedAttribute = expandAttribute(attrId, normalizeAttributeFragment(body), contexts)

        entityService.replaceAttribute(entityId, expandedAttribute).bind()
            .let {
                if (it.updated.isEmpty())
                    ResourceNotFoundException(it.notUpdated[0].reason).left()
                else
                    ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>().right()
            }.bind()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.6.3.2 - Set Attribute Value
     *
     * The body is a value only Attribute fragment, which may be a JSON primitive that cannot carry a @context, so the
     * context is always taken from the Link header.
     */
    @PutMapping("/{entityId}/attrs/{attrId}/value", consumes = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun setAttributeValue(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @PathVariable attrId: String,
        @RequestBody requestBody: Mono<String>,
        @AllowedParameters(
            implemented = [QP.DATASET_ID, QP.OBSERVED_AT, QP.TYPE],
            notImplemented = [QP.LOCAL, QP.VIA]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        attrId.checkNameIsNgsiLdSupported().bind()
        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        val value = deserializeValue(requestBody.awaitFirst()).bind()
        val datasetId = queryParams.getFirst(QP.DATASET_ID.key)?.takeIf { it != JSONLD_NONE_KW }?.toUri()
        val observedAt = queryParams.getFirst(QP.OBSERVED_AT.key)
            ?.parseTimeParameter(invalidDateParameterMessage(QP.OBSERVED_AT.key))
            ?.getOrElse { raise(BadRequestDataException(it)) }
        val typeSelection = parseTypeSelection(queryParams.getFirst(QP.TYPE.key), contexts).bind()

        entityService.setAttributeValue(entityId, attrId, value, contexts, datasetId, observedAt, typeSelection).bind()

        ResponseEntity.status(HttpStatus.NO_CONTENT).build<String>()
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.5.3.1 - Retrieve Attribute Value (Attribute fragment)
     */
    @GetMapping("/{entityId}/attrs/{attrId}", produces = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun retrieveAttribute(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @PathVariable attrId: String,
        @AllowedParameters(
            implemented = [QP.DATASET_ID, QP.LANG, QP.TYPE, QP.JOIN, QP.JOIN_LEVEL],
            notImplemented = [QP.ENTITY_MAP]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val mediaType = getApplicableMediaType(httpHeaders).bind()
        val (fragment, contexts, warnings) =
            retrieveCompactedAttribute(entityId, attrId, httpHeaders, queryParams, mediaType).bind()

        prepareGetSuccessResponseHeaders(mediaType, contexts)
            .body(serializeObject(fragment))
            .addWarnings(warnings)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    /**
     * Implements TS 104 176 §7.6.3.1 - Retrieve Attribute Value (value only Attribute fragment)
     *
     * Always answers with application/json (and the context in the Link header), even if application/ld+json is
     * asked, since a value only fragment may be a JSON primitive that cannot carry a @context.
     */
    @GetMapping("/{entityId}/attrs/{attrId}/value", produces = [APPLICATION_JSON_VALUE, JSON_LD_CONTENT_TYPE])
    suspend fun retrieveAttributeValue(
        @RequestHeader httpHeaders: HttpHeaders,
        @PathVariable entityId: URI,
        @PathVariable attrId: String,
        @AllowedParameters(
            implemented = [QP.DATASET_ID, QP.LANG, QP.TYPE],
            notImplemented = [QP.ENTITY_MAP]
        )
        @RequestParam queryParams: MultiValueMap<String, String>
    ): ResponseEntity<*> = either {
        val (fragment, contexts, warnings) =
            retrieveCompactedAttribute(entityId, attrId, httpHeaders, queryParams, MediaType.APPLICATION_JSON).bind()

        prepareGetSuccessResponseHeaders(MediaType.APPLICATION_JSON, contexts)
            // the value of a JsonProperty may be null, hence the use of the mapper
            .body(mapper.writeValueAsString(fragment.getTypeAndValue().second))
            .addWarnings(warnings)
    }.fold(
        { it.toErrorResponse() },
        { it }
    )

    private suspend fun checkLocalEntityTypes(
        entityId: URI,
        queryParams: MultiValueMap<String, String>,
        contexts: List<String>
    ): Either<APIException, Unit> = either {
        parseTypeSelection(queryParams.getFirst(QP.TYPE.key), contexts).bind()
            ?.let { entityQueryService.checkEntityTypes(entityId, it).bind() }
    }

    private data class RetrievedAttribute(
        val fragment: CompactedAttributeInstance,
        val contexts: List<String>,
        val warnings: List<NGSILDWarning>
    )

    private suspend fun retrieveCompactedAttribute(
        entityId: URI,
        attrId: String,
        httpHeaders: HttpHeaders,
        queryParams: MultiValueMap<String, String>,
        mediaType: MediaType
    ): Either<APIException, RetrievedAttribute> = either {
        val contexts = getContextFromLinkHeaderOrDefault(httpHeaders, applicationProperties.contexts.core).bind()
        val entitiesQuery = composeEntitiesQueryFromGet(applicationProperties.pagination, queryParams, contexts).bind()
        ensure(entitiesQuery.linkedEntityQuery?.join != JoinType.FLAT) {
            BadRequestDataException(FLAT_JOIN_NOT_ALLOWED_ON_ATTRIBUTE_MESSAGE)
        }
        val ngsiLdDataRepresentation = parseRepresentations(queryParams, mediaType).bind()
        val expandedAttrId = expandJsonLdTerm(attrId, contexts)
        val datasetId = queryParams.getFirst(QP.DATASET_ID.key)?.takeIf { it != JSONLD_NONE_KW }?.toUri()

        val expandedEntity = entityQueryService.queryEntity(entityId).bind()
        entitiesQuery.typeSelection?.let {
            ensure(areTypesInSelection(expandedEntity.types, it)) {
                ResourceNotFoundException(entityNotFoundMessage(entityId))
            }
        }
        val attributeInstance = expandedEntity.getAttribute(expandedAttrId, datasetId)
            ?: raise(ResourceNotFoundException(attributeNotFoundMessage(attrId, entityId)))

        val entityWithAttribute = ExpandedEntity(
            mapOf(JSONLD_ID_KW to expandedEntity.id, expandedAttrId to listOf(attributeInstance))
        )
        val (entities, warnings) = linkedEntityService.processLinkedEntities(
            compactEntity(entityWithAttribute, contexts),
            entitiesQuery,
            httpHeaders
        ).bind()
        val finalEntity = entities.first().toFinalRepresentation(ngsiLdDataRepresentation)

        val fragment = finalEntity[compactTerm(expandedAttrId, contexts)] as CompactedAttributeInstance
        val fragmentWithContext = finalEntity[JSONLD_CONTEXT_KW]?.let { fragment + (JSONLD_CONTEXT_KW to it) }
            ?: fragment

        RetrievedAttribute(fragmentWithContext, contexts, warnings)
    }
}
