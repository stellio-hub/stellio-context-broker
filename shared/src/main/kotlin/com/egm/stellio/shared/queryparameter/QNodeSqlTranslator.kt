package com.egm.stellio.shared.queryparameter

import com.egm.stellio.shared.model.ExpandedEntity
import com.egm.stellio.shared.model.JSONLD_LANGUAGE_KW
import com.egm.stellio.shared.model.JSONLD_NONE_KW
import com.egm.stellio.shared.model.JSONLD_VALUE_KW
import com.egm.stellio.shared.util.JsonLdUtils
import com.egm.stellio.shared.util.JsonUtils.serializeObject
import com.egm.stellio.shared.util.escapeSingleQuotes
import com.egm.stellio.shared.util.isURI

fun QNode.toSqlJsonPath(
    jsonKeys: Set<String> = emptySet(),
    expandValues: Set<String> = emptySet(),
    langProperties: Set<String> = emptySet(),
    contexts: List<String>,
    target: ExpandedEntity? = null
): String {
    val targetExpr = if (target == null)
        "entity_payload.payload"
    else
        "'" + serializeObject(target.members).escapeSingleQuotes() + "'"

    return toSql(targetExpr, contexts) { AttributePath(it, contexts, jsonKeys, expandValues, langProperties) }
}

private fun QNode.toSql(
    targetExpr: String,
    contexts: List<String>,
    attributePathOf: (String) -> AttributePath
): String = when (this) {
    is AndNode -> "(${left.toSql(targetExpr, contexts, attributePathOf)}) AND " +
        "(${right.toSql(targetExpr, contexts, attributePathOf)})"
    is OrNode -> "(${left.toSql(targetExpr, contexts, attributePathOf)}) OR " +
        "(${right.toSql(targetExpr, contexts, attributePathOf)})"
    is NotExistsNode -> "NOT (${existsSql(targetExpr, attributePathOf(rawPath))})"
    is ExistsNode -> existsSql(targetExpr, attributePathOf(rawPath))
    is ComparisonNode -> comparisonSql(targetExpr, attributePathOf(rawPath), operator, value, contexts)
}

private fun existsSql(targetExpr: String, attrPath: AttributePath): String {
    val jsonPath = attrPath.buildJsonBExistsPath()
    return "jsonb_path_exists($targetExpr, '$jsonPath')"
}

private fun comparisonSql(
    targetExpr: String,
    attrPath: AttributePath,
    operator: ComparisonOperator,
    value: QValue,
    contexts: List<String>
): String {
    // TS 104 175 §7.2.3.3 (unequal operator): the target element must exist and meet none of the conditions of the
    // equal operator
    if (operator == ComparisonOperator.NEQ) {
        val eqSql = comparisonSql(targetExpr, attrPath, ComparisonOperator.EQ, value, contexts)
        return "(${targetElementExistsSql(targetExpr, attrPath)}) AND NOT ($eqSql)"
    }

    if (attrPath.languageTag != null) {
        return languageTagComparisonSql(targetExpr, attrPath, operator, value)
    }

    if (attrPath.isJsonKeysAttribute && attrPath.trailingPath.isNotEmpty()) {
        return jsonPropertyComparisonSql(targetExpr, attrPath, operator, value)
    }

    return when (value) {
        is RangeValue -> rangeComparisonSql(targetExpr, attrPath, value)
        is ListValue -> listComparisonSql(targetExpr, attrPath, value, contexts)
        is SingleValue -> singleValueComparisonSql(targetExpr, attrPath, operator, value, contexts)
    }
}

private fun targetElementExistsSql(targetExpr: String, attrPath: AttributePath): String =
    when {
        attrPath.languageTag != null ->
            """
                jsonb_path_exists($targetExpr, '${attrPath.buildJsonBLanguageMapFilterPath()} ?
                    (${attrPath.languageCondition()})', '{"lang": "${attrPath.languageTag}"}')
            """
        attrPath.isJsonKeysAttribute && attrPath.trailingPath.isNotEmpty() ->
            "jsonb_path_exists($targetExpr, '${attrPath.buildJsonBJsonPropertyPath()}')"
        attrPath.trailingPath.isNotEmpty() ->
            "jsonb_path_exists($targetExpr, '${attrPath.buildJsonBPropertyPath()}')"
        else -> existsSql(targetExpr, attrPath)
    }

private fun languageTagComparisonSql(
    targetExpr: String,
    attrPath: AttributePath,
    operator: ComparisonOperator,
    value: QValue
): String {
    val langFilterPath = attrPath.buildJsonBLanguageMapFilterPath()
    val lang = attrPath.languageTag ?: return "false"

    // LanguageProperty with range or list value is not specified by the NGSI-LD spec
    if (value !is SingleValue) return "false"

    val pattern = value.raw.escapeSingleQuotes()
    val langParams = """{"lang": "$lang"}"""
    return when (operator) {
        ComparisonOperator.LIKE_REGEX ->
            """
                jsonb_path_exists($targetExpr, '$langFilterPath ?
                    (${attrPath.languageCondition()} && @."$JSONLD_VALUE_KW" like_regex $pattern)', '$langParams')
            """
        ComparisonOperator.NOT_LIKE_REGEX ->
            """
                NOT (jsonb_path_exists($targetExpr, '$langFilterPath ? 
                    (${attrPath.languageCondition()} && @."$JSONLD_VALUE_KW" like_regex $pattern)', '$langParams'))
            """
        else -> {
            val sqlOp = operator.sqlOp
            val valueExpr = value.toJsonValue()
            val params = """{"lang": "$lang", "value": $valueExpr}""".escapeSingleQuotes()
            """
                jsonb_path_exists($targetExpr, '$langFilterPath ? 
                    (${attrPath.languageCondition()} && @."$JSONLD_VALUE_KW" $sqlOp ${"$"}value)', '$params')
            """
        }
    }
}

// in the expanded languageMap, the value of the @none key has no @language member
private fun AttributePath.languageCondition(): String =
    if (languageTag == JSONLD_NONE_KW) """!exists(@."$JSONLD_LANGUAGE_KW")"""
    else """@."$JSONLD_LANGUAGE_KW" == ${"$"}lang"""

private fun jsonPropertyComparisonSql(
    targetExpr: String,
    attrPath: AttributePath,
    operator: ComparisonOperator,
    value: QValue
): String {
    val jsonPath = attrPath.buildJsonBJsonPropertyPath()
    return when (value) {
        is SingleValue -> singlePathFilter(targetExpr, jsonPath, operator, value)
        is RangeValue -> rangeFilter(targetExpr, jsonPath, value)
        is ListValue -> listFilter(targetExpr, jsonPath, value)
    }
}

private fun singleValueComparisonSql(
    targetExpr: String,
    attrPath: AttributePath,
    operator: ComparisonOperator,
    value: SingleValue,
    contexts: List<String>
): String {
    val effectiveValue = if (attrPath.isExpandValuesAttribute) value.expandIfTerm(contexts) else value

    val scalarTypes = setOf(ValueType.NUMBER, ValueType.BOOLEAN, ValueType.DATE, ValueType.DATETIME, ValueType.TIME)
    return when {
        effectiveValue.type == ValueType.URI ||
            effectiveValue.type == ValueType.STRING && attrPath.isExpandValuesAttribute -> {
            uriValueSql(targetExpr, attrPath, operator, effectiveValue)
        }
        effectiveValue.type in scalarTypes -> {
            val propertyPath = attrPath.buildJsonBPropertyPath()
            val listPropertyPath = attrPath.buildJsonBListPropertyPath()
            "(${singlePathFilter(targetExpr, propertyPath, operator, effectiveValue)} OR " +
                "${singlePathFilter(targetExpr, listPropertyPath, operator, effectiveValue)})"
        }
        operator == ComparisonOperator.LIKE_REGEX || operator == ComparisonOperator.NOT_LIKE_REGEX -> {
            likeRegexMultiPathSql(targetExpr, attrPath, operator, effectiveValue)
        }
        else -> {
            stringValueSql(targetExpr, attrPath, operator, effectiveValue)
        }
    }
}

private fun uriValueSql(
    targetExpr: String,
    attrPath: AttributePath,
    operator: ComparisonOperator,
    value: SingleValue
): String {
    val preparedValue = if (value.raw.isURI()) value.raw else value.raw.removeSurrounding("\"")
    val uriValue = SingleValue(preparedValue, ValueType.URI)
    val propPath = attrPath.buildJsonBPropertyPath()
    if (attrPath.trailingPath.isNotEmpty()) return singlePathFilter(targetExpr, propPath, operator, uriValue)
    val relPath = attrPath.buildJsonBRelationshipPath()
    val vocabPath = attrPath.buildJsonBVocabPath()
    val langMapPath = attrPath.buildJsonBLanguageMapPath()
    val listPropPath = attrPath.buildJsonBListPropertyPath()
    val listRelPath = attrPath.buildJsonBListRelationshipPath()

    return """
        (${singlePathFilter(targetExpr, relPath, operator, uriValue)} OR
        ${singlePathFilter(targetExpr, propPath, operator, uriValue)} OR
        ${singlePathFilter(targetExpr, vocabPath, operator, uriValue)} OR
        ${singlePathFilter(targetExpr, langMapPath, operator, uriValue)} OR
        ${singlePathFilter(targetExpr, listPropPath, operator, uriValue)} OR
        ${singlePathFilter(targetExpr, listRelPath, operator, uriValue)})
    """
}

private fun stringValueSql(
    targetExpr: String,
    attrPath: AttributePath,
    operator: ComparisonOperator,
    value: SingleValue
): String {
    val propPath = attrPath.buildJsonBPropertyPath()
    if (attrPath.trailingPath.isNotEmpty()) return singlePathFilter(targetExpr, propPath, operator, value)
    val langMapPath = attrPath.buildJsonBLanguageMapPath()
    val listPropPath = attrPath.buildJsonBListPropertyPath()

    return """
        (${singlePathFilter(targetExpr, propPath, operator, value)} OR
            ${singlePathFilter(targetExpr, langMapPath, operator, value)} OR
            ${singlePathFilter(targetExpr, listPropPath, operator, value)})
        """
}

private fun likeRegexMultiPathSql(
    targetExpr: String,
    attrPath: AttributePath,
    operator: ComparisonOperator,
    value: SingleValue
): String {
    val pattern = value.toJsonValue().escapeSingleQuotes()
    // a trailing path addresses a member of a compound Property value (TS 104 175 §7.2.3.2)
    val paths =
        if (attrPath.trailingPath.isNotEmpty()) listOf(attrPath.buildJsonBPropertyPath())
        else listOf(
            attrPath.buildJsonBPropertyPath(),
            attrPath.buildJsonBLanguageMapPath(),
            attrPath.buildJsonBListPropertyPath()
        )
    val matches = paths.joinToString(" OR ") { "jsonb_path_exists($targetExpr, '$it ? (@ like_regex $pattern)')" }

    return if (operator == ComparisonOperator.NOT_LIKE_REGEX) "NOT ($matches)" else "($matches)"
}

private fun rangeComparisonSql(
    targetExpr: String,
    attrPath: AttributePath,
    value: RangeValue
): String {
    val propertyPath = attrPath.buildJsonBPropertyPath()
    val listPropertyPath = attrPath.buildJsonBListPropertyPath()
    return """
          (${rangeFilter(targetExpr, propertyPath, value)} OR
          ${rangeFilter(targetExpr, listPropertyPath, value)})
        """
}

private fun listComparisonSql(
    targetExpr: String,
    attrPath: AttributePath,
    value: ListValue,
    contexts: List<String>
): String {
    val valueType = value.items.firstOrNull()?.type ?: ValueType.STRING
    return if (valueType == ValueType.URI || attrPath.isExpandValuesAttribute) {
        val paths = listOf(
            attrPath.buildJsonBRelationshipPath(),
            attrPath.buildJsonBPropertyPath(),
            attrPath.buildJsonBVocabPath(),
            attrPath.buildJsonBListPropertyPath(),
            attrPath.buildJsonBListRelationshipPath()
        )
        val effectiveValue = if (attrPath.isExpandValuesAttribute) {
            ListValue(value.items.map { it.expandIfTerm(contexts) })
        } else {
            value
        }
        paths.joinToString(" OR ") { path -> listFilter(targetExpr, path, effectiveValue) }
    } else {
        """
          (${listFilter(targetExpr, attrPath.buildJsonBPropertyPath(), value)} OR
            ${listFilter(targetExpr, attrPath.buildJsonBListPropertyPath(), value)})
        """
    }
}

private fun singlePathFilter(
    targetExpr: String,
    jsonPath: String,
    operator: ComparisonOperator,
    value: SingleValue
): String {
    return when {
        value.type == ValueType.BOOLEAN -> {
            val literal = value.raw
            val sqlOp = operator.sqlOp
            """jsonb_path_exists($targetExpr, '$jsonPath ? (@ $sqlOp $literal)')"""
        }
        operator == ComparisonOperator.LIKE_REGEX -> {
            val pattern = value.toJsonValue().escapeSingleQuotes()
            """jsonb_path_exists($targetExpr, '$jsonPath ? (@ like_regex $pattern)')"""
        }
        operator == ComparisonOperator.NOT_LIKE_REGEX -> {
            val pattern = value.toJsonValue().escapeSingleQuotes()
            """NOT (jsonb_path_exists($targetExpr, '$jsonPath ? (@ like_regex $pattern)'))"""
        }
        else -> {
            val sqlOp = operator.sqlOp
            val params = value.toJsonParameterizedValue().escapeSingleQuotes()
            """jsonb_path_exists($targetExpr, '$jsonPath ? (@ $sqlOp ${"$"}value)', '$params')"""
        }
    }
}

private fun rangeFilter(
    targetExpr: String,
    jsonPath: String,
    value: RangeValue
): String {
    val minJson = value.low.toJsonValue()
    val maxJson = value.high.toJsonValue()
    val params = """{"min": $minJson, "max": $maxJson}"""
    val filter = $$"""@ >= $min && @ <= $max"""
    return """jsonb_path_exists($targetExpr, '$jsonPath ? ($filter)', '${params.escapeSingleQuotes()}')"""
}

private fun listFilter(
    targetExpr: String,
    jsonPath: String,
    value: ListValue
): String {
    val filter = value.items.joinToString(" || ") { item ->
        "@ == ${item.toJsonValue()}"
    }
    return """jsonb_path_exists($targetExpr, '$jsonPath ? (${filter.escapeSingleQuotes()})')"""
}

// URI values are also expanded, so that compact IRIs (e.g. ngsi-ld:Foo) are resolved, absolute IRIs are kept as is
private fun SingleValue.expandIfTerm(contexts: List<String>): SingleValue =
    if (type == ValueType.STRING || type == ValueType.URI)
        SingleValue(JsonLdUtils.expandJsonLdTerm(raw.removeSurrounding("\""), contexts), ValueType.URI)
    else this

private fun SingleValue.toJsonParameterizedValue(): String =
    """{"value": ${this.toJsonValue()}}"""

private fun SingleValue.toJsonValue(): String = when (type) {
    ValueType.NUMBER -> raw
    ValueType.BOOLEAN -> raw
    ValueType.STRING, ValueType.DATETIME, ValueType.DATE, ValueType.TIME -> {
        val unquoted = raw.removeSurrounding("\"")
        "\"$unquoted\""
    }
    ValueType.URI -> {
        val unquoted = raw.removeSurrounding("\"")
        "\"$unquoted\""
    }
}
