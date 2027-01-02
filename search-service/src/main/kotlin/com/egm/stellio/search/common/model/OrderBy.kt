package com.egm.stellio.search.common.model

import arrow.core.Either
import arrow.core.left
import arrow.core.raise.either
import arrow.core.raise.ensure
import com.egm.stellio.shared.model.APIException
import com.egm.stellio.shared.model.BadRequestDataException
import com.egm.stellio.shared.model.NGSILD_ID_TERM
import com.egm.stellio.shared.queryparameter.AttributePath
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidLanguageTagInOrderByMessage
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidOrderingDirectionMessage

data class OrderBy(
    val direction: Direction,
    val attributePath: AttributePath
) {

    private val isById = attributePath.term == NGSILD_ID_TERM

    /**
     * The key is computed in the select clause of a subquery, for the payload to be read only once per entity.
     */
    fun buildSqlKey(alias: String): String? =
        if (isById) null
        else "entity_ordering_key(${attributePath.buildSqlOrderingInstance()}) AS $alias"

    fun buildSql(alias: String, collation: String): String {
        val directionSql = when (direction) {
            Direction.ASC -> "ASC"
            Direction.DESC -> "DESC"
            Direction.DIST_ASC -> "ASC"
            Direction.DIST_DESC -> "DESC"
        }
        val keys =
            if (isById) listOf("""entity_id COLLATE "$collation"""")
            else listOf(
                "($alias).datatype",
                "($alias).number",
                """($alias).string COLLATE "$collation"""",
                "($alias).other"
            )
        return keys.joinToString(", ") { "$it $directionSql NULLS LAST" }
    }

    companion object {
        fun fromParam(
            param: String,
            contexts: List<String>,
            jsonKeys: Set<String> = emptySet(),
            langProperties: Set<String> = emptySet()
        ): Either<APIException, OrderBy> = either {
            val attributePath = AttributePath(
                param.substringBefore(';', param),
                contexts,
                jsonKeys = jsonKeys,
                langProperties = langProperties
            )
            ensure(!attributePath.hasInvalidLanguageTag) {
                BadRequestDataException(invalidLanguageTagInOrderByMessage(attributePath.term))
            }
            OrderBy(
                Direction.fromString(param.substringAfter(';', Direction.ASC.value)).bind(),
                attributePath
            )
        }
    }

    enum class Direction(val value: String) {
        ASC("asc"),
        DESC("desc"),
        DIST_ASC("dist-asc"),
        DIST_DESC("dist-desc");

        companion object {
            fun fromString(key: String): Either<APIException, Direction> = either {
                Direction.entries.find { it.value == key }
                    ?: return BadRequestDataException(invalidOrderingDirectionMessage(key)).left()
            }
        }
    }
}
