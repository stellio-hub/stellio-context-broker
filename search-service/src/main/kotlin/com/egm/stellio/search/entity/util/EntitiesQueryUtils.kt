package com.egm.stellio.search.entity.util

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.right
import com.egm.stellio.search.common.model.OrderingParams
import com.egm.stellio.search.common.model.Query
import com.egm.stellio.search.entity.model.EntitiesQueryFromGet
import com.egm.stellio.search.entity.model.EntitiesQueryFromPost
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.AttributeProjection
import com.egm.stellio.shared.model.AttributeProjection.Companion.parsePickOmitParameters
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.NotImplementedException
import com.egm.stellio.shared.model.isWildcardTypeSelection
import com.egm.stellio.shared.queryparameter.GeoQuery.Companion.parseGeoQueryParameters
import com.egm.stellio.shared.queryparameter.LinkedEntityQuery.Companion.parseLinkedEntityQueryParameters
import com.egm.stellio.shared.queryparameter.PaginationQuery.Companion.parsePaginationParameters
import com.egm.stellio.shared.queryparameter.QueryParameter
import com.egm.stellio.shared.queryparameter.parseQQuery
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.ATTRIBUTES_WITH_PICK_OR_OMIT_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.DISTRIBUTION_NOT_IMPLEMENTED
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.ENTITY_MEMBER_IN_PICK_AND_OMIT_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.KEEP_AND_DROP_BOTH_PROVIDED_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.MISSING_REQUIRED_PURGE_QUERY_PARAMETER_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.MISSING_REQUIRED_QUERY_MEMBER_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.MISSING_REQUIRED_QUERY_PARAMETER_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.TYPE_WILDCARD_WITH_LOCAL_EQUAL_FALSE
import com.egm.stellio.shared.util.JsonLdUtils
import com.egm.stellio.shared.util.checkLanguageTags
import com.egm.stellio.shared.util.decode
import com.egm.stellio.shared.util.expandTypeSelection
import com.egm.stellio.shared.util.parseAttrsParameter
import com.egm.stellio.shared.util.parseQueryParameter
import com.egm.stellio.shared.util.parseTypeSelection
import com.egm.stellio.shared.util.toListOfUri
import com.egm.stellio.shared.util.validateIdPattern
import com.egm.stellio.shared.util.validateScopeQ
import org.springframework.util.MultiValueMap

fun composeEntitiesQueryFromGet(
    defaultPagination: ApplicationProperties.Pagination,
    queryParams: MultiValueMap<String, String>,
    contexts: List<String>
): Either<APIException, EntitiesQueryFromGet> = either {
    val ids = queryParams.getFirst(QueryParameter.ID.key)?.split(",").orEmpty().toListOfUri().toSet()
    val localParameter = queryParams.getFirst(QueryParameter.LOCAL.key)?.toBoolean()
    val (typeSelection, local) = // type=* implies local=true
        if (queryParams.getFirst(QueryParameter.TYPE.key)?.isWildcardTypeSelection() == true) {
            ensure(localParameter != false) { BadRequestDataException(TYPE_WILDCARD_WITH_LOCAL_EQUAL_FALSE) }
            null to true
        } else
            parseTypeSelection(queryParams.getFirst(QueryParameter.TYPE.key), contexts).bind() to
                (localParameter ?: false)

    val idPattern = validateIdPattern(queryParams.getFirst(QueryParameter.ID_PATTERN.key)).bind()

    /**
     * Decoding query parameters is not supported by default so a call to a decode function was added query
     * with the right parameters values
     */
    val q = queryParams.getFirst(QueryParameter.Q.key)?.decode()?.let {
        parseQQuery(it).bind()
    }
    val scopeQ = validateScopeQ(queryParams.getFirst(QueryParameter.SCOPEQ.key)).bind()
    val attrs = parseAttrsParameter(queryParams.getFirst(QueryParameter.ATTRS.key), contexts).bind()
    val (pick, omit) = parsePickOmitParameters(
        queryParams.getFirst(QueryParameter.PICK.key),
        queryParams.getFirst(QueryParameter.OMIT.key)
    ).bind()
    validateMutualAttrsProjectionAttributesExclusion(attrs, pick, omit).bind()
    val datasetId = parseQueryParameter(queryParams.getFirst(QueryParameter.DATASET_ID.key))
    val paginationQuery = parsePaginationParameters(
        queryParams,
        defaultPagination.limitDefault,
        defaultPagination.limitMax
    ).bind()

    val geoQuery = parseGeoQueryParameters(queryParams.toSingleValueMap(), contexts).bind()
    val linkedEntityQuery = parseLinkedEntityQueryParameters(
        queryParams.getFirst(QueryParameter.JOIN.key),
        queryParams.getFirst(QueryParameter.JOIN_LEVEL.key),
        queryParams.getFirst(QueryParameter.CONTAINED_BY.key)
    ).bind()

    val jsonKeys = parseQueryParameter(queryParams.getFirst(QueryParameter.JSON_KEYS.key))
    val expandValues = parseQueryParameter(queryParams.getFirst(QueryParameter.EXPAND_VALUES.key))
    val langProperties = parseQueryParameter(queryParams.getFirst(QueryParameter.LANG_PROPERTIES.key))
    val ordering = OrderingParams.fromUnparsedParams(
        queryParams.getFirst(QueryParameter.ORDER_BY.key)?.split(','),
        queryParams.getFirst(QueryParameter.COLLATION.key),
        contexts,
        jsonKeys,
        langProperties
    ).bind()
    q?.checkLanguageTags(langProperties, contexts)?.bind()

    EntitiesQueryFromGet(
        ids = ids,
        typeSelection = typeSelection,
        idPattern = idPattern,
        q = q,
        scopeQ = scopeQ,
        paginationQuery = paginationQuery,
        attrs = attrs,
        pick = pick,
        omit = omit,
        datasetId = datasetId,
        geoQuery = geoQuery,
        linkedEntityQuery = linkedEntityQuery,
        local = local,
        ordering = ordering,
        contexts = contexts,
        jsonKeys = jsonKeys,
        expandValues = expandValues,
        langProperties = langProperties
    )
}

fun EntitiesQueryFromGet.validateMinimalQueryEntitiesParameters(): Either<APIException, EntitiesQueryFromGet> = either {
    if (
        geoQuery == null &&
        q == null &&
        typeSelection.isNullOrEmpty() &&
        attrs.isEmpty() &&
        !local
    )
        return@either BadRequestDataException(MISSING_REQUIRED_QUERY_PARAMETER_MESSAGE)
            .left().bind<EntitiesQueryFromGet>()

    this@validateMinimalQueryEntitiesParameters
}

fun EntitiesQueryFromGet.validateMinimalPurgeEntitiesParameters(
    keep: Set<String>,
    drop: Set<String>
): Either<APIException, EntitiesQueryFromGet> =
    if (keep.isNotEmpty() && drop.isNotEmpty())
        BadRequestDataException(KEEP_AND_DROP_BOTH_PROVIDED_MESSAGE).left()
    else if (
        typeSelection.isNullOrEmpty() &&
        keep.isEmpty() &&
        drop.isEmpty() &&
        q == null &&
        geoQuery == null &&
        !local
    )
        BadRequestDataException(MISSING_REQUIRED_PURGE_QUERY_PARAMETER_MESSAGE).left()
    else
        this.right()

fun composeEntitiesQueryFromPost(
    defaultPagination: ApplicationProperties.Pagination,
    query: Query,
    queryParams: MultiValueMap<String, String>,
    contexts: List<String>
): Either<APIException, EntitiesQueryFromPost> = either {
    val localParameter = queryParams.getFirst(QueryParameter.LOCAL.key)?.toBoolean()
    val hasWildcardEntitySelector = query.entities?.any { it.typeSelection.isWildcardTypeSelection() } ?: false
    val local =
        if (hasWildcardEntitySelector) {
            ensure(localParameter != false) { BadRequestDataException(TYPE_WILDCARD_WITH_LOCAL_EQUAL_FALSE) }
            true
        } else localParameter ?: false
    ensure(localParameter != false) { NotImplementedException(DISTRIBUTION_NOT_IMPLEMENTED) }
    val entitySelectors = query.entities?.map { entitySelector ->
        entitySelector.validate().bind()
            .copy(typeSelection = expandTypeSelection(entitySelector.typeSelection, contexts)!!)
    }
    val q = query.q?.let { parseQQuery(it).bind() }
    val langProperties = query.langProperties.orEmpty()
    q?.checkLanguageTags(langProperties, contexts)?.bind()
    val attrs = query.attrs.orEmpty().map { JsonLdUtils.expandJsonLdTerm(it.trim(), contexts) }.toSet()
    val (pick, omit) = parsePickOmitParameters(
        query.pick?.joinToString(","),
        query.omit?.joinToString(",")
    ).bind()
    validateMutualAttrsProjectionAttributesExclusion(attrs, pick, omit).bind()
    val datasetId = query.datasetId.orEmpty().toSet()
    val geoQuery = query.geoQ?.let {
        val geoQueryElements = mapOf(
            "geometry" to query.geoQ.geometry,
            "coordinates" to query.geoQ.coordinates.toString(),
            "georel" to query.geoQ.georel,
            "geoproperty" to query.geoQ.geoproperty
        )
        parseGeoQueryParameters(geoQueryElements, contexts).bind()
    }
    val linkedEntityQuery = parseLinkedEntityQueryParameters(
        query.join,
        query.joinLevel?.toString(),
        query.containedBy?.joinToString(",")
    ).bind()

    val paginationQuery = parsePaginationParameters(
        queryParams,
        defaultPagination.limitDefault,
        defaultPagination.limitMax
    ).bind()

    val jsonKeys = query.jsonKeys.orEmpty().toSet()
    val ordering = OrderingParams.fromUnparsedParams(
        query.ordering?.orderBy,
        query.ordering?.collation,
        contexts,
        jsonKeys,
        langProperties
    ).bind()
    val expandValues = query.expandValues.orEmpty().toSet()
    // too wide query (TS 104 175 §10.4.3.4)
    ensure(!entitySelectors.isNullOrEmpty() || attrs.isNotEmpty() || q != null || geoQuery != null || local) {
        BadRequestDataException(MISSING_REQUIRED_QUERY_MEMBER_MESSAGE)
    }

    EntitiesQueryFromPost(
        entitySelectors = entitySelectors,
        q = q,
        scopeQ = validateScopeQ(query.scopeQ).bind(),
        paginationQuery = paginationQuery,
        attrs = attrs,
        pick = pick,
        omit = omit,
        datasetId = datasetId,
        geoQuery = geoQuery,
        linkedEntityQuery = linkedEntityQuery,
        local = local,
        ordering = ordering,
        contexts = contexts,
        jsonKeys = jsonKeys,
        expandValues = expandValues,
        langProperties = langProperties
    )
}

fun validateMutualAttrsProjectionAttributesExclusion(
    attrs: Set<String>,
    pick: List<AttributeProjection>,
    omit: List<AttributeProjection>
): Either<APIException, Unit> =
    if (attrs.isNotEmpty() && (pick.isNotEmpty() || omit.isNotEmpty()))
        BadRequestDataException(ATTRIBUTES_WITH_PICK_OR_OMIT_MESSAGE).left()
    else if (pick.intersect(omit).isNotEmpty())
        BadRequestDataException(ENTITY_MEMBER_IN_PICK_AND_OMIT_MESSAGE).left()
    else Unit.right()
