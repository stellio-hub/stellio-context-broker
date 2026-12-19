package com.egm.stellio.search.temporal.util

import arrow.core.Either
import arrow.core.flatMap
import arrow.core.getOrElse
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensure
import arrow.core.right
import com.egm.stellio.search.common.model.OrderBy.Direction
import com.egm.stellio.search.common.model.OrderingParams
import com.egm.stellio.search.common.model.Query
import com.egm.stellio.search.entity.model.EntitiesQuery
import com.egm.stellio.search.entity.util.composeEntitiesQueryFromGet
import com.egm.stellio.search.entity.util.composeEntitiesQueryFromPost
import com.egm.stellio.search.entity.util.validateMinimalQueryEntitiesParameters
import com.egm.stellio.search.temporal.model.AttributeInstance
import com.egm.stellio.search.temporal.model.TemporalEntitiesQuery
import com.egm.stellio.search.temporal.model.TemporalEntitiesQueryFromGet
import com.egm.stellio.search.temporal.model.TemporalEntitiesQueryFromPost
import com.egm.stellio.search.temporal.model.TemporalQuery
import com.egm.stellio.search.temporal.model.TemporalQuery.Aggregate
import com.egm.stellio.search.temporal.model.TemporalQuery.Timerel
import com.egm.stellio.shared.config.ApplicationProperties
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.COMPACTED_ENTITY_CORE_MEMBERS
import com.egm.stellio.shared.model.ExpandedTerm
import com.egm.stellio.shared.model.InvalidRequestException
import com.egm.stellio.shared.model.NGSILD_ID_TERM
import com.egm.stellio.shared.model.TooManyResultsException
import com.egm.stellio.shared.model.getRootAttributesToOmit
import com.egm.stellio.shared.model.getRootAttributesToPick
import com.egm.stellio.shared.model.removeAttributes
import com.egm.stellio.shared.queryparameter.OptionsValue
import com.egm.stellio.shared.queryparameter.QueryParameter
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidDateParameterMessage
import com.egm.stellio.shared.util.ErrorMessages.Temporal.AGGR_METHODS_MANDATORY_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Temporal.DIFFERENT_TEMPORAL_REPRESENTATIONS_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Temporal.END_TIME_AT_MANDATORY_FOR_BETWEEN_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Temporal.FIRSTN_AND_LASTN_BOTH_PROVIDED_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Temporal.ORDER_BY_ONLY_ON_ID_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.Temporal.invalidTemporalPaginationValueMessage
import com.egm.stellio.shared.util.ErrorMessages.Temporal.invalidTemporalRepresentationMessage
import com.egm.stellio.shared.util.ErrorMessages.Temporal.tooHighTemporalLimitMessage
import com.egm.stellio.shared.util.ErrorMessages.Temporal.unrecognizedAggregationMethodMessage
import com.egm.stellio.shared.util.JsonLdUtils.expandJsonLdTerm
import com.egm.stellio.shared.util.hasValueInOptionsParam
import com.egm.stellio.shared.util.parseTimeParameter
import org.springframework.util.MultiValueMap
import org.springframework.util.MultiValueMapAdapter
import java.time.ZonedDateTime
import java.util.Optional

const val WHOLE_TIME_RANGE_DURATION = "PT0S"

fun composeTemporalEntitiesQueryFromGet(
    defaultPagination: ApplicationProperties.Pagination,
    requestParams: MultiValueMap<String, String>,
    contexts: List<String>,
    inQueryEntities: Boolean = false
): Either<APIException, TemporalEntitiesQueryFromGet> = either {
    val entitiesQueryFromGet = composeEntitiesQueryFromGet(
        defaultPagination,
        requestParams,
        contexts
    ).bind()
    if (inQueryEntities)
        entitiesQueryFromGet.validateMinimalQueryEntitiesParameters().bind()
    checkOrderingOnIdOnly(entitiesQueryFromGet.ordering).bind()
    val temporalRepresentation = extractTemporalRepresentation(requestParams).bind()
    val withAudit = hasValueInOptionsParam(
        Optional.ofNullable(requestParams.getFirst(QueryParameter.OPTIONS.key)),
        OptionsValue.AUDIT
    ).bind()
    val temporalQuery =
        buildTemporalQuery(requestParams, defaultPagination, inQueryEntities, temporalRepresentation).bind()
    val expandedPickOmitAttributes = expandAttributesFromPickOmit(entitiesQueryFromGet, contexts)

    TemporalEntitiesQueryFromGet(
        entitiesQuery = entitiesQueryFromGet,
        expandedPickOmitAttributes = expandedPickOmitAttributes,
        temporalQuery = temporalQuery,
        temporalRepresentation = temporalRepresentation,
        withAudit = withAudit
    )
}

fun composeTemporalEntitiesQueryFromPost(
    defaultPagination: ApplicationProperties.Pagination,
    query: Query,
    requestParams: MultiValueMap<String, String>,
    contexts: List<String>
): Either<APIException, TemporalEntitiesQuery> = either {
    val entitiesQueryFromPost = composeEntitiesQueryFromPost(
        defaultPagination,
        query,
        requestParams,
        contexts
    ).bind()
    checkOrderingOnIdOnly(entitiesQueryFromPost.ordering).bind()
    val temporalRepresentation = extractTemporalRepresentation(requestParams).bind()

    val withAudit = hasValueInOptionsParam(
        Optional.ofNullable(requestParams.getFirst(QueryParameter.OPTIONS.key)),
        OptionsValue.AUDIT
    ).bind()
    val temporalParams = mapOf(
        QueryParameter.TIMEREL.key to listOfNotNull(query.temporalQ?.timerel),
        QueryParameter.TIMEAT.key to listOfNotNull(query.temporalQ?.timeAt),
        QueryParameter.ENDTIMEAT.key to listOfNotNull(query.temporalQ?.endTimeAt),
        QueryParameter.AGGRPERIODDURATION.key to listOfNotNull(query.temporalQ?.aggrPeriodDuration),
        QueryParameter.AGGRMETHODS.key to listOfNotNull(query.temporalQ?.aggrMethods?.joinToString(",")),
        QueryParameter.LASTN.key to listOfNotNull(query.temporalQ?.lastN?.toString()),
        QueryParameter.FIRSTN.key to listOfNotNull(query.temporalQ?.firstN?.toString()),
        QueryParameter.OFFSETN.key to listOfNotNull(requestParams.getFirst(QueryParameter.OFFSETN.key)),
        QueryParameter.TIMEPROPERTY.key to listOfNotNull(query.temporalQ?.timeproperty)
    )
    val temporalQuery = buildTemporalQuery(
        MultiValueMapAdapter(temporalParams),
        defaultPagination,
        true,
        temporalRepresentation
    ).bind()
    val expandedPickOmitAttributes = expandAttributesFromPickOmit(entitiesQueryFromPost, contexts)

    TemporalEntitiesQueryFromPost(
        entitiesQuery = entitiesQueryFromPost,
        expandedPickOmitAttributes = expandedPickOmitAttributes,
        temporalQuery = temporalQuery,
        temporalRepresentation = temporalRepresentation,
        withAudit = withAudit
    )
}

@SuppressWarnings("ReturnCount")
fun buildTemporalQuery(
    params: MultiValueMap<String, String>,
    pagination: ApplicationProperties.Pagination,
    inQueryEntities: Boolean = false,
    temporalRepresentation: TemporalRepresentation,
): Either<APIException, TemporalQuery> {
    val timerelParam = params.getFirst(QueryParameter.TIMEREL.key)
    val timeAtParam = params.getFirst(QueryParameter.TIMEAT.key)
    val endTimeAtParam = params.getFirst(QueryParameter.ENDTIMEAT.key)
    val withAggregatedValues = temporalRepresentation == TemporalRepresentation.AGGREGATED_VALUES
    val aggrPeriodDurationParam =
        if (withAggregatedValues)
            params.getFirst(QueryParameter.AGGRPERIODDURATION.key) ?: WHOLE_TIME_RANGE_DURATION
        else null
    val aggrMethodsParam = params.getFirst(QueryParameter.AGGRMETHODS.key)
    val timeproperty = params.getFirst(QueryParameter.TIMEPROPERTY.key)?.let {
        AttributeInstance.TemporalProperty.fromTimeProperty(it).getOrElse { apiException ->
            return apiException.left()
        }
    } ?: AttributeInstance.TemporalProperty.OBSERVED_AT

    val endTimeAt = endTimeAtParam?.parseTimeParameter(invalidDateParameterMessage(QueryParameter.ENDTIMEAT.key))
        ?.getOrElse {
            return BadRequestDataException(it).left()
        }

    val (timerel, timeAt) = buildTimerelAndTime(timerelParam, timeAtParam, inQueryEntities).getOrElse {
        return BadRequestDataException(it).left()
    }

    if (timerel == Timerel.BETWEEN && endTimeAtParam == null)
        return BadRequestDataException(END_TIME_AT_MANDATORY_FOR_BETWEEN_MESSAGE).left()

    if (withAggregatedValues && aggrMethodsParam == null)
        return BadRequestDataException(AGGR_METHODS_MANDATORY_MESSAGE).left()

    val aggregate = aggrMethodsParam?.split(",")?.map {
        if (Aggregate.isSupportedAggregate(it))
            Aggregate.forMethod(it)!!
        else
            return BadRequestDataException(unrecognizedAggregationMethodMessage(it)).left()
    }

    val temporalPagination = parseTemporalPagination(params, pagination).getOrElse { return it.left() }
    val (firstN, lastN, offsetN) = temporalPagination
    val limit = firstN ?: lastN ?: pagination.temporalLimitDefault

    return TemporalQuery(
        timerel = timerel,
        timeAt = timeAt,
        endTimeAt = endTimeAt,
        aggrPeriodDuration = aggrPeriodDurationParam,
        aggrMethods = aggregate,
        instanceLimit = limit,
        lastN = lastN,
        firstN = firstN,
        offsetN = offsetN ?: 0,
        timeproperty = timeproperty
    ).right()
}

private fun parseTemporalPagination(
    params: MultiValueMap<String, String>,
    pagination: ApplicationProperties.Pagination
): Either<APIException, Triple<Int?, Int?, Int?>> = either {
    fun parse(parameter: QueryParameter, minimum: Int): Int? = params.getFirst(parameter.key)?.let { value ->
        value.toIntOrNull()?.takeIf { it >= minimum }
            ?: raise(BadRequestDataException(invalidTemporalPaginationValueMessage(parameter.key, minimum)))
    }

    val firstN = parse(QueryParameter.FIRSTN, 1)
    val lastN = parse(QueryParameter.LASTN, 1)
    if (firstN != null && lastN != null)
        raise(BadRequestDataException(FIRSTN_AND_LASTN_BOTH_PROVIDED_MESSAGE))
    val offsetN = parse(QueryParameter.OFFSETN, 0)
    val limit = firstN ?: lastN
    if (limit != null && limit > pagination.temporalLimitMax) {
        val parameter = if (firstN != null) QueryParameter.FIRSTN.key else QueryParameter.LASTN.key
        raise(TooManyResultsException(tooHighTemporalLimitMessage(parameter, limit, pagination.temporalLimitMax)))
    }
    Triple(firstN, lastN, offsetN)
}

fun buildTimerelAndTime(
    timerelParam: String?,
    timeAtParam: String?,
    inQueryEntities: Boolean
): Either<String, Pair<Timerel?, ZonedDateTime?>> =
    // when querying a specific temporal entity, timeAt and timerel are optional
    if (timerelParam == null && timeAtParam == null && !inQueryEntities) {
        Pair(null, null).right()
    } else if (timerelParam != null && timeAtParam != null) {
        val timeRelResult = try {
            Timerel.valueOf(timerelParam.uppercase()).right()
        } catch (_: IllegalArgumentException) {
            "'timerel' is not valid, it should be one of 'before', 'between', or 'after'".left()
        }

        timeRelResult.flatMap { timerel ->
            timeAtParam.parseTimeParameter(invalidDateParameterMessage(QueryParameter.TIMEAT.key))
                .map {
                    Pair(timerel, it)
                }
        }
    } else {
        "'timerel' and 'time' must be used in conjunction".left()
    }

private fun expandAttributesFromPickOmit(
    entitiesQueryFromGet: EntitiesQuery,
    contexts: List<String>
): Pair<Set<ExpandedTerm>, Set<ExpandedTerm>> =
    entitiesQueryFromGet.let {
        Pair(
            it.pick.removeAttributes(COMPACTED_ENTITY_CORE_MEMBERS),
            it.omit.removeAttributes(COMPACTED_ENTITY_CORE_MEMBERS)
        )
    }.let {
        Pair(
            it.first.getRootAttributesToPick().map { attr -> expandJsonLdTerm(attr, contexts) }.toSet(),
            it.second.getRootAttributesToOmit().map { attr -> expandJsonLdTerm(attr, contexts) }.toSet()
        )
    }

private fun extractTemporalRepresentation(
    queryParams: MultiValueMap<String, String>
): Either<APIException, TemporalRepresentation> = either {
    val optionsParam = Optional.ofNullable(queryParams.getFirst(QueryParameter.OPTIONS.key))
    val formatParam = queryParams.getFirst(QueryParameter.FORMAT.key)
    return if (formatParam != null) {
        TemporalRepresentation.fromString(formatParam)
    } else {
        if (!optionsParam.isEmpty) {
            val hasTemporal = hasValueInOptionsParam(optionsParam, OptionsValue.TEMPORAL_VALUES).bind()
            val hasAggregated = hasValueInOptionsParam(optionsParam, OptionsValue.AGGREGATED_VALUES).bind()
            when {
                hasTemporal && hasAggregated ->
                    BadRequestDataException(DIFFERENT_TEMPORAL_REPRESENTATIONS_MESSAGE).left()
                hasTemporal -> TemporalRepresentation.TEMPORAL_VALUES.right()
                hasAggregated -> TemporalRepresentation.AGGREGATED_VALUES.right()
                else -> TemporalRepresentation.NORMALIZED.right()
            }
        } else
            TemporalRepresentation.NORMALIZED.right()
    }
}

enum class TemporalRepresentation(val key: String) {
    TEMPORAL_VALUES("temporalValues"),
    AGGREGATED_VALUES("aggregatedValues"),
    NORMALIZED("normalized");
    companion object {
        fun fromString(key: String): Either<APIException, TemporalRepresentation> = either {
            TemporalRepresentation.entries.find { it.key == key }
                ?: return InvalidRequestException(invalidTemporalRepresentationMessage(key)).left()
        }
    }
}

// TS 104 175 §11.3.3.4 and TS 104 176 §8.2.3.1: a temporal query can only be ordered by id, ascending or descending
private fun checkOrderingOnIdOnly(ordering: OrderingParams): Either<APIException, Unit> = either {
    if (ordering.orderBy.isEmpty()) return@either
    val orderBy = ordering.orderBy.singleOrNull()
    ensure(
        orderBy != null &&
            orderBy.attributePath.term == NGSILD_ID_TERM &&
            orderBy.direction in setOf(Direction.ASC, Direction.DESC)
    ) {
        BadRequestDataException(ORDER_BY_ONLY_ON_ID_MESSAGE)
    }
}
