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
            contexts: List<String>,
            jsonKeys: Set<String> = emptySet(),
            langProperties: Set<String> = emptySet()
        ): Either<APIException, OrderingParams> = either {
            OrderingParams(
                orderBy = orderBy.orEmpty().map {
                    OrderBy.fromParam(it, contexts, jsonKeys, langProperties).bind()
                },
                collation = collation?.let { Collation.parse(it).bind() }
            )
        }
    }

    fun toSqlKeys(): List<String> =
        orderBy.mapIndexedNotNull { index, orderBy -> orderBy.buildSqlKey(keyAlias(index)) }

    // the id comes last to have a stable order, hence consistent pages, between entities having equal values
    fun toSQL() = if (orderBy.isNotEmpty())
        orderBy.withIndex().joinToString(", ", postfix = ", entity_id") { (index, orderBy) ->
            orderBy.buildSql(keyAlias(index), (collation ?: Collation.ROOT).sqlName)
        }
    else "created_at"

    private fun keyAlias(index: Int) = "ordering_key_$index"
}
