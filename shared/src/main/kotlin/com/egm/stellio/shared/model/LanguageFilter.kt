package com.egm.stellio.shared.model

import com.egm.stellio.shared.model.AttributeCompactedType.LANGUAGEPROPERTY
import com.egm.stellio.shared.queryparameter.QueryParameter
import java.util.Locale

fun CompactedEntity.toFilteredLanguageProperties(languageFilter: String): CompactedEntity {
    val transformationParameters = mapOf(QueryParameter.LANG.key to languageFilter)
    return this.mapValues { entry ->
        applyAttributeTransformation(
            entry,
            { filterLanguageProperty(it, transformationParameters) },
            { filterMultiInstanceLanguageProperty(it, transformationParameters) },
        )
    }
}

private fun filterMultiInstanceLanguageProperty(
    value: List<Map<String, Any>>,
    transformationParameters: Map<String, String>?
): Any =
    value.map {
        filterLanguageProperty(it, transformationParameters)
    }

private fun filterLanguageProperty(value: Map<String, Any>, transformationParameters: Map<String, String>?): Any {
    val languageFilter = transformationParameters?.get(QueryParameter.LANG.key)!!
    val attributeCompactedType = value[NGSILD_TYPE_TERM]?.let {
        AttributeCompactedType.forKey(value[NGSILD_TYPE_TERM] as String)
    }

    return when {
        attributeCompactedType != LANGUAGEPROPERTY ->
            filterOtherAttribute(value, transformationParameters, languageFilter)
        value.containsKey(NGSILD_LANGUAGEMAP_TERM) ->
            filterNormalizedLanguageProperty(value, transformationParameters, languageFilter)
        value.containsKey(NGSILD_LANGUAGEMAPS_TERM) ->
            filterTemporalValuesLanguageProperty(value, languageFilter)
        // aggregated representation, the aggregated values are not language strings
        else -> value
    }
}

private fun filterNormalizedLanguageProperty(
    value: Map<String, Any>,
    transformationParameters: Map<String, String>?,
    languageFilter: String
): Map<String, Any?> {
    val languageMap = value[NGSILD_LANGUAGEMAP_TERM] as Map<String, Any>
    val bestLocaleMatch = bestLocaleMatch(languageFilter, languageMap)

    return value.map { entry ->
        when {
            entry.key == NGSILD_TYPE_TERM ->
                NGSILD_TYPE_TERM to NGSILD_PROPERTY_TERM
            entry.key == NGSILD_LANGUAGEMAP_TERM ->
                NGSILD_VALUE_TERM to languageMap[bestLocaleMatch]
            isSubAttribute(entry) ->
                entry.key to filterLanguageProperty(entry.value as Map<String, Any>, transformationParameters)
            else ->
                entry.key to entry.value
        }
    }.toMap()
        .plus(NGSILD_LANG_TERM to bestLocaleMatch)
}

private fun filterOtherAttribute(
    value: Map<String, Any>,
    transformationParameters: Map<String, String>?,
    languageFilter: String
): Map<String, Any> =
    value.map { entry ->
        when {
            entry.key in setOf(NGSILD_ENTITY_TERM, NGSILD_ENTITY_LIST_TERM) && entry.value is Map<*, *> ->
                entry.key to (entry.value as CompactedEntity).toFilteredLanguageProperties(languageFilter)
            entry.key in setOf(NGSILD_ENTITY_TERM, NGSILD_ENTITY_LIST_TERM) && entry.value is List<*> ->
                entry.key to (entry.value as List<CompactedEntity>).map {
                    it.toFilteredLanguageProperties(languageFilter)
                }
            isSubAttribute(entry) ->
                entry.key to filterLanguageProperty(entry.value as Map<String, Any>, transformationParameters)
            else -> entry.key to entry.value
        }
    }.toMap()

private fun bestLocaleMatch(languageFilter: String, languageMap: Map<String, Any>): String {
    val propertyLocales = languageMap.keys.sorted()
    return Locale.filterTags(Locale.LanguageRange.parse(languageFilter), propertyLocales)
        .getOrElse(0) { _ ->
            // as the list is sorted, @none is the first in the list if it exists
            propertyLocales.first()
        }
}

private fun filterTemporalValuesLanguageProperty(value: Map<String, Any>, languageFilter: String): Map<String, Any> {
    val filteredInstances = (value[NGSILD_LANGUAGEMAPS_TERM] as List<List<Any>>).map { (languageMapMember, time) ->
        val languageMap = (languageMapMember as Map<String, Any>)[NGSILD_LANGUAGEMAP_TERM] as Map<String, Any>
        val lang = bestLocaleMatch(languageFilter, languageMap)
        FilteredLanguageInstance(listOf(languageMap.getValue(lang), time), lang)
    }
    val lang = filteredInstances.map { it.lang }.toSet().singleOrNull()

    return value.minus(NGSILD_LANGUAGEMAPS_TERM)
        .plus(NGSILD_TYPE_TERM to NGSILD_PROPERTY_TERM)
        .plus(NGSILD_VALUES_TERM to filteredInstances.map { it.valueAndTime })
        .plus(lang?.let { mapOf(NGSILD_LANG_TERM to it) }.orEmpty())
}

private data class FilteredLanguageInstance(val valueAndTime: List<Any>, val lang: String)

// other members, like the instanceId or deletedAt of a temporal instance, are kept as they are
private fun isSubAttribute(entry: Map.Entry<String, Any>): Boolean =
    !JSONLD_COMPACTED_ATTRIBUTE_CORE_MEMBERS.contains(entry.key) && entry.value is Map<*, *>
