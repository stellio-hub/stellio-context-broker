package com.egm.stellio.search.common.model

import arrow.core.Either
import arrow.core.raise.either
import com.egm.stellio.shared.model.APIException

/**
 * An OrderingParams data type as defined in TS 104 175 §5.2.6.7.5.
 *
 */
data class OrderingParams(
    val orderBy: List<OrderBy> = emptyList(),
    val collation: Collation? = null,
    val geometry: String? = null,
    val coordinates: List<Any>? = null,
) {

    companion object {
        fun fromUnparsedParams(
            orderBy: List<String>?,
            collation: String?,
            contexts: List<String>
        ): Either<APIException, OrderingParams> = either {
            OrderingParams(
                orderBy = orderBy?.map { OrderBy.fromParam(it, contexts).bind() } ?: emptyList(),
                collation = collation?.let { Collation.parse(it).bind() }
            )
        }
    }

    // the id comes last to have a stable order, hence consistent pages, between entities having equal values
    fun toSQL() = if (orderBy.isNotEmpty())
        orderBy.joinToString(", ", postfix = ", entity_payload.entity_id") {
            it.buildSql((collation ?: Collation.ROOT).sqlName)
        }
    else "entity_payload.created_at"
}
