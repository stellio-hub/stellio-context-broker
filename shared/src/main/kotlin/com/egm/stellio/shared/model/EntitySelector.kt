package com.egm.stellio.shared.model

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import com.egm.stellio.shared.util.ErrorMessages.GenericValidation.invalidUriMessage
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.INVALID_ID_PATTERN_MESSAGE
import com.egm.stellio.shared.util.ErrorMessages.QueryParameter.invalidTypeSelectionMessage
import com.fasterxml.jackson.annotation.JsonProperty
import java.net.URI
import java.util.regex.Pattern

// an entity type selection as per TS 104 175 §7.2.2
typealias EntityTypeSelection = String
const val ENTITY_TYPE_WILDCARD = "*"

fun EntityTypeSelection.isWildcardTypeSelection(): Boolean =
    trim() == ENTITY_TYPE_WILDCARD

private val typeSelectionOperatorsRegex = "[,;|]".toRegex()

// every operand must be non-blank and parentheses balanced, e.g. "", "A|", "(A" or "A;;B" are rejected
fun EntityTypeSelection.isValidTypeSelection(): Boolean {
    var depth = 0
    val balanced = all { c ->
        if (c == '(') depth++ else if (c == ')') depth--
        depth >= 0
    } && depth == 0
    return balanced && replace("(", "").replace(")", "").split(typeSelectionOperatorsRegex).none { it.isBlank() }
}

/**
 * EntitySelector type as defined in TS 104 175 §5.2.6.6.3
 */
data class EntitySelector(
    val id: URI?,
    val idPattern: String?,
    @JsonProperty(value = "type")
    val typeSelection: EntityTypeSelection
) {
    fun validate(): Either<APIException, EntitySelector> = either {
        id?.let { ensure(it.isAbsolute) { BadRequestDataException(invalidUriMessage("$it")) } }
        idPattern?.let {
            ensure(runCatching { Pattern.compile(it) }.isSuccess) {
                BadRequestDataException(INVALID_ID_PATTERN_MESSAGE)
            }
        }
        ensure(typeSelection.isValidTypeSelection()) {
            BadRequestDataException(invalidTypeSelectionMessage(typeSelection))
        }
        this@EntitySelector
    }
}

val orRegex = "^(.*)[|,](.*)$".toRegex()
val andRegex = "^(.*);(.*)$".toRegex()
val innerParanthesisRegex = "\\(([^()]*)\\)".toRegex()

fun areTypesInSelection(types: List<ExpandedTerm>, typeSelection: EntityTypeSelection): Boolean {
    var processedTypeSelection = typeSelection

    // calculate all parenthesis before any other operation
    while (innerParanthesisRegex.containsMatchIn(processedTypeSelection)) {
        innerParanthesisRegex.find(processedTypeSelection)?.let { matches ->
            val groups = matches.groups.drop(1)
            groups.forEach {
                processedTypeSelection = processedTypeSelection
                    .replace("(${it!!.value})", areTypesInSelection(types, it.value).toString())
            }
        }
    }

    // treat OR operation
    orRegex.find(processedTypeSelection)?.let {
        return areTypesInSelection(types, it.groups[1]!!.value) || areTypesInSelection(types, it.groups[2]!!.value)
    }

    // treat AND operation
    andRegex.find(processedTypeSelection)?.let {
        return areTypesInSelection(types, it.groups[1]!!.value) && areTypesInSelection(types, it.groups[2]!!.value)
    }

    // treat already calculated value
    processedTypeSelection.toBooleanStrictOrNull()?.let { return it }

    return types.contains(processedTypeSelection)
}
